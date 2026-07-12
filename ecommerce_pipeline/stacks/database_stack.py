"""
DatabaseStack — RDS PostgreSQL 15

WHAT PROBLEM DOES RDS SOLVE?
    Running a database yourself means: installing Postgres, patching the OS,
    managing backups, setting up replication, monitoring disk, handling
    failover. RDS (Relational Database Service) manages all of this:
        • Automated backups (point-in-time recovery up to 35 days)
        • OS and engine patching (scheduled maintenance windows)
        • Multi-AZ failover (<60s automatic failover to standby)
        • Monitoring via CloudWatch (CPU, IOPS, connections, free storage)
        • Encryption at rest (AES-256) and in transit (SSL)

SECRETS MANAGER vs ENVIRONMENT VARIABLES:
    Naive approach: store DB password in Lambda environment variable
        • Problem 1: visible in plaintext in AWS console, CloudFormation
        • Problem 2: no rotation — if compromised, you manually update everywhere
        • Problem 3: in git history if you accidentally commit it
        • Problem 4: no audit trail of who accessed it

    Secrets Manager approach:
        • Secret is encrypted at rest with KMS
        • Lambda retrieves it at runtime via API call (never in code or config)
        • Audit trail: CloudTrail logs every GetSecretValue call
        • Automatic rotation: Secrets Manager can rotate DB passwords on a
          schedule, updating both the secret AND the RDS instance password
          automatically — no downtime
        • Fine-grained access: IAM policy says "only this Lambda role can
          read this secret" — not the whole team
        • Cost: $0.40/secret/month + $0.05/10K API calls

    In production, always use Secrets Manager (or Parameter Store for
    non-sensitive config). Never hardcode credentials.

SINGLE-AZ vs MULTI-AZ RDS:
    Single-AZ (what we use):
        • One database instance in one AZ
        • If AZ fails: database is unavailable until AWS recovers it (~1-30 min)
        • Cost: you pay for one instance (db.t3.micro = ~$13/mo)
        • Use for: dev, test, learning, non-critical workloads

    Multi-AZ:
        • Primary + synchronous standby in a different AZ
        • AWS keeps standby in sync via synchronous replication
        • If primary fails: automatic failover to standby in <60 seconds
        • Applications reconnect to the same endpoint — transparent
        • Cost: 2x instance cost (two db.t3.micro = ~$26/mo)
        • Use for: production workloads where >60s downtime is unacceptable

    When would you need Multi-AZ in the real world?
        • E-commerce checkout: every second of downtime = lost revenue
        • Financial systems: data loss is legally unacceptable
        • SLA with 99.9%+ uptime: Single-AZ can't meet that during AZ failures

    Multi-AZ does NOT help with read scaling — for that, use Read Replicas.
    Multi-AZ is purely for high availability (HA) / failover.

gp2 vs gp3 STORAGE:
    gp2: $0.115/GB-month, IOPS tied to volume size (3 IOPS/GB, min 100)
    gp3: $0.08/GB-month, baseline 3000 IOPS regardless of size + configurable

    gp2 is the free tier eligible option (20GB = 100 IOPS baseline = adequate
    for learning). gp3 is better for production but not free-tier eligible.
    We use gp2 here explicitly for free tier compatibility.
"""

import aws_cdk as cdk
from aws_cdk import (
    aws_ec2 as ec2,
    aws_rds as rds,
    aws_secretsmanager as secretsmanager,
)
from constructs import Construct


class DatabaseStack(cdk.Stack):

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        vpc: ec2.Vpc,
        rds_security_group: ec2.SecurityGroup,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------------------
        # SECRETS MANAGER — generate and store DB credentials
        # -------------------------------------------------------------------
        # generate_secret_string: Secrets Manager generates a random password
        # following the rules you specify. The secret stores a JSON blob:
        #   {"username": "postgres", "password": "<generated>"}
        #
        # Lambda will call secretsmanager.get_secret_value(SecretId=ARN)
        # at runtime and parse this JSON. The password never appears in CDK
        # code, CloudFormation templates, or Lambda config.
        #
        # exclude_characters: common DB password special chars that cause
        # connection string parsing issues (@ and / break postgres:// URLs).
        # -------------------------------------------------------------------
        self.db_secret = secretsmanager.Secret(
            self, "DbCredentials",
            secret_name="ecommerce/rds/credentials",
            description="RDS PostgreSQL credentials for ecommerce pipeline",
            generate_secret_string=secretsmanager.SecretStringGenerator(
                secret_string_template='{"username": "postgres"}',
                generate_string_key="password",
                exclude_characters="@/\"' ",
                password_length=32,
            ),
        )

        # -------------------------------------------------------------------
        # RDS SUBNET GROUP — tells RDS which subnets are eligible for placement
        # -------------------------------------------------------------------
        # We put RDS in the ISOLATED subnets (no internet access at all).
        # RDS doesn't need outbound internet access — it only needs to accept
        # inbound connections from Lambda, which is in the PRIVATE_WITH_EGRESS
        # subnets. The security group enforces that restriction.
        #
        # A DB subnet group requires subnets in at least 2 AZs (AWS requirement
        # for RDS), even for Single-AZ instances — this lets AWS choose the
        # best AZ and supports future Multi-AZ upgrades without re-configuration.
        # -------------------------------------------------------------------
        db_subnet_group = rds.SubnetGroup(
            self, "DbSubnetGroup",
            description="RDS subnet group - isolated subnets only",
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(
                subnet_type=ec2.SubnetType.PRIVATE_ISOLATED,
            ),
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        # -------------------------------------------------------------------
        # RDS POSTGRESQL 15 INSTANCE
        # -------------------------------------------------------------------
        # engine: PostgreSQL 15.x — the engine version. AWS supports multiple
        #   minor versions; we pin to POSTGRESQL_15 (latest minor auto-selected).
        #
        # instance_type: db.t3.micro = 2 vCPU, 1GB RAM. The t-series are
        #   "burstable" — they accumulate CPU credits at idle and spend them
        #   during spikes. Great for learning workloads. For sustained load,
        #   use m-series (general purpose) or r-series (memory optimised).
        #
        # allocated_storage: 20GB — minimum for gp2 (and free tier maximum).
        #   Our pipeline will store dimension tables (customers, products) and
        #   aggregated reports. 20GB is more than enough.
        #
        # storage_type: gp2 for free tier. gp2 gives 3 IOPS/GB = 60 IOPS for
        #   20GB. That's low but adequate for single-user learning demos.
        #
        # multi_az=False: Single-AZ for cost savings ($13/mo vs $26/mo).
        #
        # publicly_accessible=False: CRITICAL — RDS will not get a public IP.
        #   Only accessible from within the VPC.
        #
        # deletion_protection=False: allows `cdk destroy` to delete the DB.
        #   In production: ALWAYS set to True. A junior engineer won't
        #   accidentally delete production data.
        #
        # backup_retention=Duration.days(7): automated daily backups kept for
        #   7 days. AWS takes them automatically. Free up to DB storage size.
        #
        # preferred_maintenance_window: when AWS can patch the instance.
        #   Mon 03:00-05:00 UTC = low-traffic window. Patches cause ~60s restart.
        # -------------------------------------------------------------------
        self.rds_instance = rds.DatabaseInstance(
            self, "EcommerceDb",
            engine=rds.DatabaseInstanceEngine.postgres(
                version=rds.PostgresEngineVersion.VER_15,
            ),
            instance_type=ec2.InstanceType.of(
                ec2.InstanceClass.T3,
                ec2.InstanceSize.MICRO,
            ),
            vpc=vpc,
            subnet_group=db_subnet_group,
            security_groups=[rds_security_group],
            instance_identifier="ecommerce-db",
            database_name="ecommerce",
            credentials=rds.Credentials.from_secret(self.db_secret),
            allocated_storage=20,
            storage_type=rds.StorageType.GP2,
            multi_az=False,
            publicly_accessible=False,
            deletion_protection=False,
            backup_retention=cdk.Duration.days(7),
            delete_automated_backups=True,   # clean up on cdk destroy
            preferred_maintenance_window="Mon:03:00-Mon:05:00",
            # auto_minor_version_upgrade: let AWS apply minor patch versions
            # automatically during the maintenance window. Safe — minor versions
            # are backward compatible. Major version upgrades require manual action.
            auto_minor_version_upgrade=True,
            # Enable Performance Insights for query-level monitoring.
            # Free tier: 7-day retention. Paid: $0.02/vCPU-hr for longer retention.
            enable_performance_insights=True,
            performance_insight_retention=rds.PerformanceInsightRetention.DEFAULT,
            # CloudWatch log exports: publish slow query and error logs.
            # Cost: CloudWatch Logs ingestion ($0.50/GB) + storage ($0.03/GB/mo).
            # Worth it for debugging connection and query issues.
            cloudwatch_logs_exports=["postgresql"],
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        # -------------------------------------------------------------------
        # OUTPUTS
        # -------------------------------------------------------------------
        cdk.CfnOutput(self, "DbEndpoint", value=self.rds_instance.db_instance_endpoint_address)
        cdk.CfnOutput(self, "DbPort", value=self.rds_instance.db_instance_endpoint_port)
        cdk.CfnOutput(self, "DbSecretArn", value=self.db_secret.secret_arn)
        cdk.CfnOutput(self, "DbInstanceIdentifier", value="ecommerce-db")
