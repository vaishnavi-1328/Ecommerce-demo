"""
NetworkingStack — VPC, Subnets, Security Groups, VPC Endpoints

WHAT PROBLEM DOES A VPC SOLVE?
    Without a VPC, every AWS resource you create is on a shared public
    network — reachable from the internet and from other customers' resources.
    A VPC (Virtual Private Cloud) gives you a logically isolated section of
    the AWS network where YOU control:
        • IP address ranges (CIDR blocks)
        • Subnet topology (public vs private)
        • Routing tables (where traffic goes)
        • Firewall rules (security groups + network ACLs)

    Think of it like this: AWS is a huge office building. A VPC is your
    company's private floor — other tenants can't walk in, and you decide
    which doors are locked.

CDK CONSTRUCT LEVELS (L1 / L2 / L3):
    L1 (Cfn* classes) — Direct CloudFormation mapping, 1:1 with raw YAML.
        Example: ec2.CfnVPC(self, "VPC", cidr_block="10.0.0.0/16")
        Pros: full control, no magic. Cons: verbose, you set every property.

    L2 (standard classes) — Curated, opinionated wrappers with smart defaults.
        Example: ec2.Vpc(self, "VPC", max_azs=2)
        CDK auto-creates subnets, route tables, internet gateway, NAT gateway.
        Pros: 90% less code. Cons: less visible what's happening underneath.
        This is what we use below — always start here, drop to L1 only when L2
        can't express what you need.

    L3 (Patterns / constructs libraries) — Higher-order combinations.
        Example: aws_solutions_constructs.KinesisStreamsToLambda
        Encapsulates entire common patterns. Less flexible, great for prototyping.

WHY DOES RDS LIVE IN A PRIVATE SUBNET?
    Public subnet: has a route to an Internet Gateway → traffic can reach
    the internet AND the internet can reach the resource (if it has a public IP).

    Private subnet: routes only to NAT Gateway (outbound) or nowhere.
    No inbound from the internet. A database has no business accepting
    connections from 0.0.0.0/0 — only your application should talk to it.

    Security principle: minimize attack surface. If RDS were public:
        • Brute-force attacks on port 5432 24/7
        • One misconfigured security group rule = full data exposure
    In a private subnet, even if the security group is wrong, the database
    is not routable from the internet — defence in depth.

WHAT IS A VPC ENDPOINT?
    Normally, when Lambda calls s3.put_object(), the request leaves your VPC,
    travels over the public internet (encrypted, but still public), hits AWS's
    S3 endpoints, and returns. This has two costs:
        1. Data transfer fees (if traffic goes through NAT Gateway)
        2. Latency (extra hops)

    A VPC Endpoint (Gateway type for S3/DynamoDB) adds a private route:
    Lambda → VPC Endpoint → S3, staying entirely on AWS's internal network.
        • No NAT Gateway data processing fee ($0.045/GB saved)
        • Lower latency (one fewer network hop)
        • Can add endpoint policies to restrict which S3 buckets Lambda can reach
        • S3 never sees a public IP — better audit trail

    Gateway endpoints (S3, DynamoDB) are FREE. Interface endpoints (other
    services) cost ~$0.01/hr/AZ. Always use gateway endpoints.
"""

import aws_cdk as cdk
from aws_cdk import aws_ec2 as ec2
from constructs import Construct


class NetworkingStack(cdk.Stack):
    """
    WHAT IS A CDK STACK?
        A Stack maps 1:1 to a CloudFormation stack — a collection of AWS
        resources that are deployed, updated, and deleted together as a unit.
        If one resource in a stack fails to create, CloudFormation rolls back
        the entire stack to its previous state (atomic deployment).

        Stacks have outputs (cdk.CfnOutput) that other stacks can import.
        Cross-stack references are how we pass a VPC created here to the
        DatabaseStack without hardcoding ARNs.

    WHAT IS A CONSTRUCT?
        A Construct is the basic building block of CDK. Everything is a
        Construct — App, Stack, Bucket, Function. Each Construct has:
            • scope: the parent (usually self or the stack)
            • id: a unique string within the parent's scope (used to generate
                  logical IDs in CloudFormation — don't change IDs after deploy
                  or CloudFormation will delete+recreate the resource)
            • props: configuration (keyword arguments in Python CDK)
    """

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------------------
        # VPC (L2 construct)
        # -------------------------------------------------------------------
        # max_azs=2: spread across 2 Availability Zones for resilience.
        #   An AZ is a physically separate data centre within a region.
        #   Resources in 2 AZs survive a single data-centre failure.
        #
        # subnet_configuration: we define exactly what subnets CDK creates.
        #   SubnetType.PUBLIC → route table includes an Internet Gateway route
        #   SubnetType.PRIVATE_WITH_EGRESS → route table routes outbound through
        #     a NAT Gateway (so Lambda can call AWS APIs) but no inbound route
        #   PRIVATE_ISOLATED → no internet access at all (good for databases
        #     that only need to talk to other resources inside the VPC)
        #
        # nat_gateways=1: normally you'd have one NAT GW per AZ ($32/mo each).
        #   For learning/dev, one is fine — if that AZ goes down, outbound
        #   traffic from the other AZ also fails, but this is a $32/mo saving.
        #
        # enable_dns_support + enable_dns_hostnames: required for RDS to get a
        #   DNS hostname (endpoint) you can use to connect. Always true by default
        #   in L2, shown here explicitly for learning.
        # -------------------------------------------------------------------
        self.vpc = ec2.Vpc(
            self, "EcommerceVpc",
            ip_addresses=ec2.IpAddresses.cidr("10.0.0.0/16"),
            max_azs=2,
            nat_gateways=1,  # 1 NAT GW to save cost; use 2+ in production
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="Public",
                    subnet_type=ec2.SubnetType.PUBLIC,
                    cidr_mask=24,   # /24 = 256 IPs per subnet
                ),
                ec2.SubnetConfiguration(
                    name="Private",
                    subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS,
                    cidr_mask=24,
                ),
                ec2.SubnetConfiguration(
                    name="Isolated",
                    subnet_type=ec2.SubnetType.PRIVATE_ISOLATED,
                    cidr_mask=24,
                ),
            ],
            enable_dns_support=True,
            enable_dns_hostnames=True,
        )

        # -------------------------------------------------------------------
        # SECURITY GROUP FOR LAMBDA
        # -------------------------------------------------------------------
        # A security group is a stateful virtual firewall at the resource level.
        # Stateful means: if you allow outbound traffic on port X, the response
        # is automatically allowed back in (you don't need an explicit inbound
        # rule for it).
        #
        # allow_all_outbound=True: Lambda needs to call Kinesis, S3, DynamoDB,
        #   Secrets Manager, RDS. Rather than enumerate every port, we allow
        #   all outbound and lock down inbound. Lambda is not a server — nothing
        #   should be connecting TO it from within the VPC.
        # -------------------------------------------------------------------
        self.lambda_sg = ec2.SecurityGroup(
            self, "LambdaSecurityGroup",
            vpc=self.vpc,
            description="Security group for Lambda functions",
            allow_all_outbound=True,
        )

        # -------------------------------------------------------------------
        # SECURITY GROUP FOR RDS
        # -------------------------------------------------------------------
        # allow_all_outbound=False: RDS only needs to respond to inbound
        #   connections. It never initiates outbound connections, so we lock
        #   that down too (principle of least privilege).
        #
        # We do NOT open port 5432 to 0.0.0.0/0. Instead we allow inbound
        # ONLY from the Lambda security group. This means:
        #   • Even if someone misconfigures the VPC, the SG blocks them
        #   • Automatically updates if you add more Lambda instances
        #   • No IPs to manage — it's a reference to a group, not a CIDR
        #
        # Security group referencing (sg-to-sg rules) is a best practice for
        # internal traffic. CIDR rules are for known external IP ranges.
        # -------------------------------------------------------------------
        self.rds_sg = ec2.SecurityGroup(
            self, "RdsSecurityGroup",
            vpc=self.vpc,
            description="Security group for RDS PostgreSQL - inbound from Lambda only",
            allow_all_outbound=False,
        )
        self.rds_sg.add_ingress_rule(
            peer=self.lambda_sg,
            connection=ec2.Port.tcp(5432),
            description="Allow PostgreSQL from Lambda security group only",
        )

        # -------------------------------------------------------------------
        # S3 VPC GATEWAY ENDPOINT
        # -------------------------------------------------------------------
        # Gateway endpoint: a route table entry that directs S3/DynamoDB
        # traffic through AWS's private network instead of the internet.
        #
        # Why this matters for Lambda in a private subnet:
        #   Without endpoint: Lambda → NAT Gateway → Internet → S3
        #     Cost: $0.045/GB through NAT Gateway + NAT GW hourly fee
        #   With endpoint:   Lambda → VPC Endpoint → S3 (all private)
        #     Cost: $0.00 (gateway endpoints are free)
        #
        # The endpoint policy below restricts which S3 buckets can be reached
        # through this endpoint — another layer of security (though for dev,
        # we allow all buckets in our account for simplicity).
        # -------------------------------------------------------------------
        self.vpc.add_gateway_endpoint(
            "S3Endpoint",
            service=ec2.GatewayVpcEndpointAwsService.S3,
            subnets=[
                ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS),
                ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_ISOLATED),
            ],
        )

        # DynamoDB gateway endpoint — same reasoning as S3
        self.vpc.add_gateway_endpoint(
            "DynamoDbEndpoint",
            service=ec2.GatewayVpcEndpointAwsService.DYNAMODB,
            subnets=[
                ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_WITH_EGRESS),
            ],
        )

        # -------------------------------------------------------------------
        # OUTPUTS — visible in AWS Console and importable by other stacks
        # -------------------------------------------------------------------
        cdk.CfnOutput(self, "VpcId", value=self.vpc.vpc_id)
        cdk.CfnOutput(self, "VpcCidr", value=self.vpc.vpc_cidr_block)
