"""
ApiStack — API Gateway + CloudFront Distribution

WHAT PROBLEM DOES API GATEWAY SOLVE?
    Lambda functions can't be called directly from a browser (no HTTP endpoint).
    API Gateway is a fully managed HTTP/REST/WebSocket proxy that:
        • Gives Lambda a stable HTTPS URL
        • Handles authentication (Cognito, API keys, IAM, Lambda authorisers)
        • Rate limiting and throttling (prevent abuse / cost runaway)
        • Request/response transformation (convert query params to Lambda event)
        • Usage plans (give API consumers different rate limits / quotas)
        • Caching (cache Lambda responses for N seconds — saves Lambda invocations)

WHAT PROBLEM DOES CLOUDFRONT SOLVE?
    S3 can serve static files, but:
        • S3 website endpoints are HTTP only (no HTTPS on custom domains without extra work)
        • S3 is regional — users in Sydney hit US-East-1 with high latency
        • S3 public bucket = security risk
        • No compression, no caching headers management

    CloudFront is a CDN (Content Delivery Network) with 450+ edge locations globally:
        • HTTPS with free SSL/TLS certificate (AWS Certificate Manager)
        • Cache files at edge locations → users get files from nearest PoP (Point of Presence)
        • S3 bucket stays private — only CloudFront can read it (OAC)
        • Compression (gzip/brotli) at the edge → smaller files, faster loads
        • WAF integration (Web Application Firewall) for production security

    Price: $0.0085/10K HTTPS requests (US/EU) — basically free for demos.
    Free tier: 1TB data transfer/month and 10M requests/month for 12 months.

API GATEWAY TYPES:
    REST API (v1): full-featured, more expensive ($3.50/million calls)
    HTTP API (v2): cheaper ($1.00/million calls), fewer features, lower latency
    WebSocket API: bidirectional, for real-time apps (chat, gaming)

    For our simple read API: HTTP API (v2) is perfect — lower cost, simpler config.
    We'd use REST API if we needed: request validation schemas, usage plans,
    API keys, or AWS WAF integration at the API level.

CORS (Cross-Origin Resource Sharing):
    When the React dashboard (served from CloudFront domain) calls the API
    (different domain), browsers enforce CORS — they require the API to
    explicitly allow requests from the dashboard's origin.
    Without CORS: browser blocks the request before it even reaches Lambda.
"""

import aws_cdk as cdk
from aws_cdk import (
    aws_apigatewayv2 as apigwv2,
    aws_apigatewayv2_integrations as apigwv2_integrations,
    aws_cloudfront as cloudfront,
    aws_cloudfront_origins as origins,
    aws_s3 as s3,
    aws_lambda as lambda_,
)
from constructs import Construct


class ApiStack(cdk.Stack):

    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        data_generator_fn: lambda_.Function,
        api_handler_fn: lambda_.Function,
        **kwargs,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------------------
        # DASHBOARD BUCKET — hosts React frontend, served via CloudFront
        # -------------------------------------------------------------------
        # Kept in ApiStack (not StorageStack) so the OAI and bucket live in the
        # same stack, avoiding a cross-stack dependency cycle.
        # -------------------------------------------------------------------
        dashboard_bucket = s3.Bucket(
            self, "DashboardBucket",
            bucket_name=cdk.Fn.sub(
                "ecommerce-dashboard-${AWS::AccountId}-${AWS::Region}"
            ),
            versioned=False,
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            removal_policy=cdk.RemovalPolicy.DESTROY,
            auto_delete_objects=True,
        )

        # -------------------------------------------------------------------
        # HTTP API (API Gateway v2)
        # -------------------------------------------------------------------
        # cors_preflight: browsers send an OPTIONS preflight before cross-origin
        # requests. We configure CORS here at the API Gateway level so Lambda
        # doesn't need to add Access-Control-Allow-Origin headers itself.
        #
        # allow_origins=["*"]: allow any origin for demo purposes.
        #   In production: specify your CloudFront domain exactly.
        #   Example: allow_origins=["https://d1abc123.cloudfront.net"]
        # -------------------------------------------------------------------
        self.http_api = apigwv2.HttpApi(
            self, "EcommerceApi",
            api_name="ecommerce-api",
            description="E-commerce pipeline demo API",
            cors_preflight=apigwv2.CorsPreflightOptions(
                allow_origins=["*"],
                allow_methods=[
                    apigwv2.CorsHttpMethod.GET,
                    apigwv2.CorsHttpMethod.POST,
                    apigwv2.CorsHttpMethod.OPTIONS,
                ],
                allow_headers=["Content-Type", "Authorization"],
                max_age=cdk.Duration.days(1),
            ),
        )

        # Lambda integration: wrap the Lambda function as an HTTP API target.
        # payload_format_version=VERSION_2_0: newer, simpler event format.
        #   v1.0: verbose event with separate path params, query string, etc.
        #   v2.0: cleaner flat event structure, HTTP API default.
        generator_integration = apigwv2_integrations.HttpLambdaIntegration(
            "GeneratorIntegration",
            handler=data_generator_fn,
            payload_format_version=apigwv2.PayloadFormatVersion.VERSION_2_0,
        )

        # POST /generate — trigger data generation for the demo
        self.http_api.add_routes(
            path="/generate",
            methods=[apigwv2.HttpMethod.POST],
            integration=generator_integration,
        )

        # GET /generate — health check / info
        self.http_api.add_routes(
            path="/generate",
            methods=[apigwv2.HttpMethod.GET],
            integration=generator_integration,
        )

        # KPI handler routes — /health, /kpis, /kpis/history
        kpi_integration = apigwv2_integrations.HttpLambdaIntegration(
            "KpiIntegration",
            handler=api_handler_fn,
            payload_format_version=apigwv2.PayloadFormatVersion.VERSION_2_0,
        )
        for path in ["/health", "/kpis", "/kpis/history"]:
            self.http_api.add_routes(
                path=path,
                methods=[apigwv2.HttpMethod.GET],
                integration=kpi_integration,
            )

        # -------------------------------------------------------------------
        # CLOUDFRONT ORIGIN ACCESS IDENTITY (OAI)
        # -------------------------------------------------------------------
        # OAI is the classic approach for locking S3 to CloudFront.
        # CloudFront presents the OAI when fetching from S3; the bucket policy
        # only allows GetObject for this OAI principal — direct S3 URLs return 403.
        # (The newer OAC / S3OriginAccessControl L2 construct requires a later
        # CDK version; OAI achieves the same security guarantee here.)
        # -------------------------------------------------------------------
        oai = cloudfront.OriginAccessIdentity(
            self, "DashboardOAI",
            comment="OAI for ecommerce dashboard bucket",
        )
        # S3Origin automatically grants the OAI read access on the bucket
        # when wired into the Distribution — no explicit grant_read needed.

        # -------------------------------------------------------------------
        # CLOUDFRONT DISTRIBUTION
        # -------------------------------------------------------------------
        # default_behavior: how CloudFront handles requests for the root
        #   and all paths not matched by additional_behaviors.
        #   origin: the S3 bucket (private, accessed via OAI)
        #   viewer_protocol_policy: redirect HTTP → HTTPS automatically
        #   cache_policy: how long CloudFront caches responses
        #
        # CACHING_OPTIMIZED: CloudFront's managed cache policy with aggressive
        #   caching for static assets (JS, CSS, images). TTL: 1-31536000s.
        #   For the React app: good. For API: use CACHING_DISABLED.
        #
        # price_class: CloudFront has three price tiers by edge location coverage.
        #   PRICE_CLASS_100: US, Canada, Europe (cheapest, still fast for most)
        #   PRICE_CLASS_200: + Asia, Middle East, Africa
        #   PRICE_CLASS_ALL: global (most expensive)
        #   For a demo/portfolio project: PRICE_CLASS_100 is fine.
        # -------------------------------------------------------------------
        self.distribution = cloudfront.Distribution(
            self, "DashboardDistribution",
            default_behavior=cloudfront.BehaviorOptions(
                origin=origins.S3Origin(
                    dashboard_bucket,
                    origin_access_identity=oai,
                ),
                viewer_protocol_policy=cloudfront.ViewerProtocolPolicy.REDIRECT_TO_HTTPS,
                cache_policy=cloudfront.CachePolicy.CACHING_OPTIMIZED,
                compress=True,
            ),
            # SPA routing: React Router uses client-side routing.
            # If a user navigates directly to /dashboard/orders, CloudFront
            # asks S3 for that file (doesn't exist) → 403.
            # This error_responses config catches 403/404 and serves index.html
            # instead, letting React Router handle the route client-side.
            error_responses=[
                cloudfront.ErrorResponse(
                    http_status=403,
                    response_http_status=200,
                    response_page_path="/index.html",
                    ttl=cdk.Duration.seconds(0),
                ),
                cloudfront.ErrorResponse(
                    http_status=404,
                    response_http_status=200,
                    response_page_path="/index.html",
                    ttl=cdk.Duration.seconds(0),
                ),
            ],
            default_root_object="index.html",
            price_class=cloudfront.PriceClass.PRICE_CLASS_100,
            comment="E-commerce pipeline dashboard",
        )

        # -------------------------------------------------------------------
        # OUTPUTS
        # -------------------------------------------------------------------
        cdk.CfnOutput(self, "ApiEndpoint", value=self.http_api.api_endpoint)
        cdk.CfnOutput(
            self, "DashboardUrl",
            value=f"https://{self.distribution.distribution_domain_name}",
        )
        cdk.CfnOutput(self, "CloudFrontDistributionId", value=self.distribution.distribution_id)
        cdk.CfnOutput(self, "DashboardBucketName", value=dashboard_bucket.bucket_name)
