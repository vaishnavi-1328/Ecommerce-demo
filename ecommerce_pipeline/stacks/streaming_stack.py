"""
StreamingStack — Kinesis Data Streams

═══════════════════════════════════════════════════════════════════
KINESIS vs KAFKA vs SQS vs FIREHOSE — THE FULL COMPARISON
═══════════════════════════════════════════════════════════════════

Problem they all solve: decoupling producers from consumers
    Producer: "I generated an event, don't want to wait for processing"
    Consumer: "I want to process events at my own pace"

────────────────────────────────────────────────────────────────
KINESIS DATA STREAMS (what we use)
────────────────────────────────────────────────────────────────
    • Managed, serverless (you control shards, AWS manages the hardware)
    • Records ordered within a shard, stored for 24hrs-7 days
    • Multiple independent consumers can read the SAME data (fan-out)
    • Pull model: consumers poll the stream and checkpoint progress
    • Record size: up to 1MB
    • Shard = ordered lane with 1MB/s write, 2MB/s read capacity

    Use when:
        → You need ordered delivery within a partition
        → Multiple consumers need the same data (analytics + storage + alerts)
        → You want to replay past events (stream retention)
        → Sub-second latency is required

    Price: $0.015/shard-hr (provisioned) = ~$11/month for 1 shard
           $0.08/GB ingested
           Enhanced fan-out: +$0.015/shard-hr/consumer

────────────────────────────────────────────────────────────────
KINESIS FIREHOSE (NOT what we use, but worth knowing)
────────────────────────────────────────────────────────────────
    • Fully managed, zero-code delivery of streaming data to destinations
    • Destinations: S3, Redshift, OpenSearch, Splunk, HTTP endpoint
    • Automatically buffers, compresses, encrypts, partitions by time
    • NO replay — records are not stored in Firehose itself
    • Latency: 60 seconds minimum (buffering window)
    • Can transform records with Lambda before delivery

    Kinesis Streams vs Firehose:
        Streams: "I need to process data myself in real-time with custom code"
        Firehose: "I just want data to land in S3/Redshift automatically"

    In many architectures: Streams → Lambda (real-time processing) AND
    Streams → Firehose (persistent landing in S3) simultaneously.
    We implement this with Lambda writing to S3 directly (same outcome).

    Price: $0.029/GB ingested (more expensive per GB but simpler)

────────────────────────────────────────────────────────────────
SQS (Simple Queue Service)
────────────────────────────────────────────────────────────────
    • Message queue (not a stream) — point-to-point
    • Each message is consumed ONCE and deleted (no replay, no fan-out)
    • Decouples microservices: "process this order" tasks
    • FIFO queues: exactly-once processing, ordered
    • Standard queues: at-least-once, best-effort ordering, massive scale
    • No shards — scales automatically
    • Visibility timeout: message hidden from other consumers during processing
    • Dead letter queue (DLQ): failed messages go here for investigation

    Use when:
        → Task queues ("send this email", "resize this image")
        → Each event should be processed exactly once by exactly one consumer
        → You don't need to replay events
        → Decoupling microservices (order service → inventory service)

    Price: Free tier 1M requests/month, then $0.40/million

────────────────────────────────────────────────────────────────
APACHE KAFKA
────────────────────────────────────────────────────────────────
    • Open-source distributed streaming platform (Confluent = commercial)
    • On AWS: run on EC2 yourself OR use MSK (Managed Streaming for Kafka)
    • Same core model as Kinesis: partitions (= shards), consumer groups,
      ordered within partition, replayable, fan-out via consumer groups
    • Kafka is more flexible: custom partition keys, compacted topics,
      exactly-once semantics (EOS), rich ecosystem (Kafka Connect, Streams)
    • Kinesis is AWS-native: integrates naturally with Lambda, Glue, Firehose

    Kinesis vs Kafka (MSK):
        Kinesis:    Simpler, serverless, AWS-native, less feature-rich
        Kafka/MSK:  More complex, requires cluster management, more powerful,
                    portable across clouds (not AWS-locked)

    Real-world rule of thumb:
        AWS-only shop → Kinesis Data Streams
        Multi-cloud or existing Kafka investment → MSK
        Need Kafka ecosystem (Kafka Connect, Schema Registry) → MSK

WHAT IS A SHARD?
    A shard is an ordered sequence of data records with fixed capacity:
        • Write: up to 1,000 records/sec OR 1MB/sec (whichever hits first)
        • Read: up to 5 transactions/sec OR 2MB/sec per consumer

    Think of shards like lanes on a highway:
        1 shard = 1 lane: handles light traffic, ordered, predictable
        10 shards = 10 lanes: 10x throughput but records split across lanes

    Partition key: when a producer writes a record, it specifies a partition
    key. Kinesis hashes the key to determine which shard receives the record.
    Records with the same partition key always go to the same shard = ordered.

    For our project: order_id as partition key → all events for order 123
    always go to the same shard → consumer sees them in order.

PROVISIONED vs ON-DEMAND (Kinesis):
    Provisioned: you specify N shards. $0.015/shard-hr. You manage scaling.
    On-demand:   auto-scales, no shard management. $0.04/GB + $0.08/per-million-records

    For 1 shard: provisioned = $11/mo. On-demand would be slightly more for
    low volume. Provisioned is cheaper for learning and predictable demos.
"""

import aws_cdk as cdk
from aws_cdk import aws_kinesis as kinesis
from constructs import Construct


class StreamingStack(cdk.Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------------------
        # KINESIS DATA STREAM
        # -------------------------------------------------------------------
        # stream_mode=PROVISIONED: we explicitly provision 1 shard.
        #   At our demo scale (~10-100 orders/minute), 1 shard is vastly
        #   over-provisioned. But it's the minimum, and cost is fixed.
        #
        # shard_count=1: must be set when mode=PROVISIONED.
        #
        # retention_period=Duration.hours(24): how long records stay in the
        #   stream after being written. Default and minimum is 24 hours.
        #   Extended: 7 days ($0.02/shard-hr extra). 365 days also available.
        #   Why retention matters: if your Lambda consumer goes down for 20hrs,
        #   it can resume from where it left off when it recovers (within 24hr).
        #   If down >24hrs: records are gone, you've lost data.
        #
        # stream_name: explicit name makes it easy to reference in other places
        #   (Lambda event source mapping, monitoring dashboards, CLI commands).
        #
        # encryption: Kinesis supports server-side encryption with KMS.
        #   For learning/dev, unencrypted is fine. Production: always encrypt.
        # -------------------------------------------------------------------
        # Use L1 (CfnStream) to explicitly disable encryption — the L2 Stream
        # construct defaults to KMS which triggers an InternalFailure in some
        # account/region combinations. For a dev/learning stream, no encryption
        # is fine; enable KMS in production.
        cfn_stream = kinesis.CfnStream(
            self, "OrdersStream",
            name="ecommerce-orders-stream",
            shard_count=1,
            retention_period_hours=24,
        )
        # Wrap the L1 resource in an IStream interface so the rest of the stacks
        # can use it with the same .stream_name / .stream_arn / grant_* API.
        self.stream = kinesis.Stream.from_stream_arn(
            self, "OrdersStreamRef",
            stream_arn=cfn_stream.attr_arn,
        )

        # -------------------------------------------------------------------
        # OUTPUTS
        # -------------------------------------------------------------------
        cdk.CfnOutput(self, "StreamName", value=self.stream.stream_name)
        cdk.CfnOutput(self, "StreamArn", value=self.stream.stream_arn)

        # LEARNING NOTE: run this in CloudShell or CLI to see your stream:
        #   aws kinesis describe-stream-summary --stream-name ecommerce-orders-stream
        #   aws kinesis list-shards --stream-name ecommerce-orders-stream
        #
        # To manually put a test record:
        #   aws kinesis put-record \
        #     --stream-name ecommerce-orders-stream \
        #     --partition-key "test-key" \
        #     --data "$(echo '{"order_id": 1}' | base64)"
        #
        # Kinesis records are base64-encoded. When Lambda receives them,
        # CDK/Lambda service decodes them before passing to your handler.
