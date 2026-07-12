"""
MonitoringStack — CloudWatch Dashboard, Alarms, and AWS Budgets

WHAT PROBLEM DOES CLOUDWATCH SOLVE?
    Without monitoring, you're flying blind:
        • Lambda throws errors → you find out when users complain
        • Kinesis falls behind → backlog grows → you find out hours later
        • RDS hits CPU 100% → queries time out → cascade failure
        • S3 PUT calls spike → bill arrives → too late to control cost

    CloudWatch is AWS's native observability platform:
        • Metrics: numeric time-series (invocations, errors, latency, CPU)
        • Logs: structured log events from Lambda, RDS, Glue
        • Alarms: trigger SNS/actions when metrics cross thresholds
        • Dashboards: visual panels for metrics — shareable URL for demos
        • Insights: log query engine (like SQL for log groups)
        • Container Insights, Lambda Insights: enhanced metric collection

    Three pillars of observability:
        Metrics: "what is happening?" (numbers over time)
        Logs:    "why is it happening?" (detailed event records)
        Traces:  "where is it happening?" (distributed request path) — X-Ray

ALARMS: ANATOMY
    Every CloudWatch alarm needs:
        metric: what to measure (e.g., Lambda error count)
        threshold: the boundary (e.g., > 5 errors)
        period: how often to sample (e.g., every 5 minutes)
        evaluation_periods: how many periods must breach before firing
        comparison: GREATER_THAN_THRESHOLD, LESS_THAN, etc.
        treat_missing_data: what to do when no data arrives
            MISSING → alarm state unknown (don't alert on Lambda idle)
            BREACHING → treat silence as an error (good for heartbeats)
            NOT_BREACHING → treat silence as OK (good for error metrics)

AWS BUDGETS:
    CloudWatch monitors operations; AWS Budgets monitors COST.
    You set a monthly dollar limit; AWS emails you at 50%, 80%, 100%.
    Budget evaluation happens 2-3x per day (not real-time).
    Budget alerts are NOT instant — you could overspend before an alert fires.
    For hard stops, use Service Control Policies (SCPs) in AWS Organizations.

    Cost: first two budgets are free; $0.02/budget/day after that.
"""

import aws_cdk as cdk
from aws_cdk import (
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
    aws_sns as sns,
    aws_sns_subscriptions as sns_subs,
    aws_budgets as budgets,
    aws_kinesis as kinesis,
    aws_s3 as s3,
    aws_dynamodb as dynamodb,
    aws_lambda as lambda_,
)
from constructs import Construct


class MonitoringStack(cdk.Stack):

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        stream: kinesis.Stream,
        raw_bucket: s3.Bucket,
        kpis_table: dynamodb.Table,
        data_generator_fn: lambda_.Function,
        stream_processor_fn: lambda_.Function,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------------------
        # SNS TOPIC — alert notification channel
        # -------------------------------------------------------------------
        # SNS (Simple Notification Service) is a pub/sub messaging service.
        # Alarms publish to this topic; subscribers (email, SMS, Lambda, etc.)
        # receive the notification.
        #
        # For production: subscribe PagerDuty, OpsGenie, or Slack webhooks.
        # For learning: subscribe your email address.
        # -------------------------------------------------------------------
        alerts_topic = sns.Topic(
            self, "AlertsTopic",
            topic_name="ecommerce-pipeline-alerts",
            display_name="E-Commerce Pipeline Alerts",
        )

        # Add an email subscription. Replace with your actual email.
        # CDK will create the subscription; AWS will send a confirmation email.
        # You must click "Confirm subscription" before alerts arrive.
        alerts_topic.add_subscription(
            sns_subs.EmailSubscription("vaish13281@gmail.com")
        )

        alarm_action = cw_actions.SnsAction(alerts_topic)

        # -------------------------------------------------------------------
        # LAMBDA ERROR ALARMS
        # -------------------------------------------------------------------
        # metric_errors(): CloudWatch auto-publishes Lambda metrics — no code
        # needed in the function. Every Lambda invocation publishes:
        #   Invocations, Errors, Duration, Throttles, ConcurrentExecutions, etc.
        #
        # Why period=5min + evaluation_periods=1 (not 1min)?
        #   Lambda errors can be transient (network blip, cold start timeout).
        #   5min window reduces alert noise. Tune to your error budget:
        #   Low tolerance (financial system) → 1min. High tolerance → 15min.
        # -------------------------------------------------------------------
        generator_errors = cloudwatch.Alarm(
            self, "GeneratorErrorAlarm",
            alarm_name="ecommerce-generator-errors",
            alarm_description="Data generator Lambda is throwing errors",
            metric=data_generator_fn.metric_errors(
                period=cdk.Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=5,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        generator_errors.add_alarm_action(alarm_action)

        processor_errors = cloudwatch.Alarm(
            self, "ProcessorErrorAlarm",
            alarm_name="ecommerce-processor-errors",
            alarm_description="Stream processor Lambda is throwing errors",
            metric=stream_processor_fn.metric_errors(
                period=cdk.Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=3,  # stricter — this function touches RDS
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        processor_errors.add_alarm_action(alarm_action)

        # -------------------------------------------------------------------
        # KINESIS ITERATOR AGE ALARM
        # -------------------------------------------------------------------
        # GetRecords.IteratorAgeMilliseconds: how far behind the consumer is
        # from the tip of the Kinesis stream (in milliseconds).
        #
        # Age = 0ms: consumer is keeping up in real-time.
        # Age = 300,000ms (5min): consumer is 5 minutes behind.
        # Age approaches retention (24hrs = 86,400,000ms): consumer is about
        #   to lose records — they'll expire before being processed.
        #
        # Alert at 1 hour = 3,600,000ms: gives time to investigate before
        # records approach the 24-hour expiry window.
        #
        # Root causes of high iterator age:
        #   • Lambda throttling (too many concurrent invocations blocked)
        #   • Lambda function timing out (each batch takes too long)
        #   • Lambda errors causing retries (bisect + retry consumes capacity)
        #   • Kinesis shard needs resharding (more throughput needed)
        # -------------------------------------------------------------------
        kinesis_age_alarm = cloudwatch.Alarm(
            self, "KinesisIteratorAgeAlarm",
            alarm_name="ecommerce-kinesis-iterator-age",
            alarm_description="Kinesis consumer is falling behind - risk of data loss",
            metric=cloudwatch.Metric(
                namespace="AWS/Kinesis",
                metric_name="GetRecords.IteratorAgeMilliseconds",
                dimensions_map={"StreamName": stream.stream_name},
                period=cdk.Duration.minutes(5),
                statistic="Maximum",
            ),
            threshold=3_600_000,   # 1 hour in ms
            evaluation_periods=2,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        kinesis_age_alarm.add_alarm_action(alarm_action)

        # Lambda throttle alarm — reserved_concurrent_executions=5 means
        # the 6th concurrent Lambda is throttled (returns ThrottlingException).
        # Throttles → Kinesis consumer falls behind → iterator age rises.
        processor_throttles = cloudwatch.Alarm(
            self, "ProcessorThrottleAlarm",
            alarm_name="ecommerce-processor-throttles",
            alarm_description="Stream processor is being throttled - check concurrency limit",
            metric=stream_processor_fn.metric_throttles(
                period=cdk.Duration.minutes(5),
                statistic="Sum",
            ),
            threshold=10,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        )
        processor_throttles.add_alarm_action(alarm_action)

        # -------------------------------------------------------------------
        # CLOUDWATCH DASHBOARD
        # -------------------------------------------------------------------
        # A dashboard is a configurable page of metric visualisations.
        # The URL is: https://<region>.console.aws.amazon.com/cloudwatch/home#dashboards:name=ecommerce-pipeline
        # You can share this URL with stakeholders during a live demo.
        #
        # Dashboard widgets:
        #   GraphWidget: line/area/stacked graph of one or more metrics
        #   AlarmStatusWidget: red/green status panel for alarms
        #   TextWidget: markdown text (section headers, links)
        #   LogQueryWidget: CloudWatch Logs Insights query results
        # -------------------------------------------------------------------
        dashboard = cloudwatch.Dashboard(
            self, "PipelineDashboard",
            dashboard_name="ecommerce-pipeline",
        )

        dashboard.add_widgets(
            cloudwatch.TextWidget(
                markdown="# E-Commerce Data Pipeline\nReal-time streaming + batch ETL monitoring",
                width=24,
                height=2,
            )
        )

        # Row 1: Lambda invocations and errors
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Lambda Invocations",
                width=12,
                height=6,
                left=[
                    data_generator_fn.metric_invocations(
                        period=cdk.Duration.minutes(5),
                        statistic="Sum",
                        label="Data Generator",
                    ),
                    stream_processor_fn.metric_invocations(
                        period=cdk.Duration.minutes(5),
                        statistic="Sum",
                        label="Stream Processor",
                    ),
                ],
            ),
            cloudwatch.GraphWidget(
                title="Lambda Errors",
                width=12,
                height=6,
                left=[
                    data_generator_fn.metric_errors(
                        period=cdk.Duration.minutes(5),
                        statistic="Sum",
                        label="Generator Errors",
                        color=cloudwatch.Color.RED,
                    ),
                    stream_processor_fn.metric_errors(
                        period=cdk.Duration.minutes(5),
                        statistic="Sum",
                        label="Processor Errors",
                        color=cloudwatch.Color.ORANGE,
                    ),
                ],
            ),
        )

        # Row 2: Kinesis metrics
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Kinesis Stream — Records Processed",
                width=12,
                height=6,
                left=[
                    cloudwatch.Metric(
                        namespace="AWS/Kinesis",
                        metric_name="GetRecords.Records",
                        dimensions_map={"StreamName": stream.stream_name},
                        period=cdk.Duration.minutes(5),
                        statistic="Sum",
                        label="Records Read",
                    ),
                    cloudwatch.Metric(
                        namespace="AWS/Kinesis",
                        metric_name="IncomingRecords",
                        dimensions_map={"StreamName": stream.stream_name},
                        period=cdk.Duration.minutes(5),
                        statistic="Sum",
                        label="Records Written",
                    ),
                ],
            ),
            cloudwatch.GraphWidget(
                title="Kinesis — Iterator Age (Consumer Lag)",
                width=12,
                height=6,
                left=[
                    cloudwatch.Metric(
                        namespace="AWS/Kinesis",
                        metric_name="GetRecords.IteratorAgeMilliseconds",
                        dimensions_map={"StreamName": stream.stream_name},
                        period=cdk.Duration.minutes(5),
                        statistic="Maximum",
                        label="Max Iterator Age (ms)",
                        color=cloudwatch.Color.ORANGE,
                    ),
                ],
            ),
        )

        # Row 3: Lambda Duration (p50, p95, p99)
        dashboard.add_widgets(
            cloudwatch.GraphWidget(
                title="Stream Processor Duration (ms)",
                width=12,
                height=6,
                left=[
                    stream_processor_fn.metric_duration(
                        period=cdk.Duration.minutes(5),
                        statistic="p50",
                        label="p50",
                    ),
                    stream_processor_fn.metric_duration(
                        period=cdk.Duration.minutes(5),
                        statistic="p95",
                        label="p95",
                        color=cloudwatch.Color.ORANGE,
                    ),
                    stream_processor_fn.metric_duration(
                        period=cdk.Duration.minutes(5),
                        statistic="p99",
                        label="p99",
                        color=cloudwatch.Color.RED,
                    ),
                ],
            ),
            cloudwatch.AlarmStatusWidget(
                title="Alarm Status",
                width=12,
                height=6,
                alarms=[
                    generator_errors,
                    processor_errors,
                    kinesis_age_alarm,
                    processor_throttles,
                ],
            ),
        )

        # -------------------------------------------------------------------
        # AWS BUDGET ALARM
        # -------------------------------------------------------------------
        # budget_type=COST: tracks actual spending (not usage units).
        # limit_amount=80: alert at $80 of a $100 budget.
        # time_unit=MONTHLY: reset every calendar month.
        #
        # notification thresholds:
        #   50% → informational (you're halfway through budget)
        #   80% → WARNING (slow down resource usage)
        #   100% → ALARM (at limit — investigate immediately)
        #
        # Budget email uses actual_spend (not forecast) so you know exactly
        # what you've spent. Forecasted alerts exist but are less reliable.
        # -------------------------------------------------------------------
        cfn_budget = budgets.CfnBudget(
            self, "ProjectBudget",
            budget=budgets.CfnBudget.BudgetDataProperty(
                budget_type="COST",
                budget_name="ecommerce-pipeline-monthly",
                time_unit="MONTHLY",
                budget_limit=budgets.CfnBudget.SpendProperty(
                    amount=80,
                    unit="USD",
                ),
                cost_filters={
                    "TagKeyValue": ["user:project$ecommerce-pipeline"],
                },
                cost_types=budgets.CfnBudget.CostTypesProperty(
                    include_tax=True,
                    include_subscription=True,
                    use_blended=False,
                ),
            ),
            notifications_with_subscribers=[
                budgets.CfnBudget.NotificationWithSubscribersProperty(
                    notification=budgets.CfnBudget.NotificationProperty(
                        notification_type="ACTUAL",
                        comparison_operator="GREATER_THAN",
                        threshold=50,
                        threshold_type="PERCENTAGE",
                    ),
                    subscribers=[
                        budgets.CfnBudget.SubscriberProperty(
                            subscription_type="EMAIL",
                            address="your-email@example.com",
                        ),
                    ],
                ),
                budgets.CfnBudget.NotificationWithSubscribersProperty(
                    notification=budgets.CfnBudget.NotificationProperty(
                        notification_type="ACTUAL",
                        comparison_operator="GREATER_THAN",
                        threshold=80,
                        threshold_type="PERCENTAGE",
                    ),
                    subscribers=[
                        budgets.CfnBudget.SubscriberProperty(
                            subscription_type="EMAIL",
                            address="your-email@example.com",
                        ),
                    ],
                ),
                budgets.CfnBudget.NotificationWithSubscribersProperty(
                    notification=budgets.CfnBudget.NotificationProperty(
                        notification_type="ACTUAL",
                        comparison_operator="GREATER_THAN",
                        threshold=100,
                        threshold_type="PERCENTAGE",
                    ),
                    subscribers=[
                        budgets.CfnBudget.SubscriberProperty(
                            subscription_type="EMAIL",
                            address="your-email@example.com",
                        ),
                    ],
                ),
            ],
        )

        # -------------------------------------------------------------------
        # OUTPUTS
        # -------------------------------------------------------------------
        cdk.CfnOutput(
            self, "DashboardUrl",
            value=f"https://{self.region}.console.aws.amazon.com/cloudwatch/home#dashboards:name=ecommerce-pipeline",
        )
        cdk.CfnOutput(self, "AlertsTopicArn", value=alerts_topic.topic_arn)
