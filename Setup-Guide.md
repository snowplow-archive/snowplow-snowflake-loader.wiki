## Using Snowplow Snowflake Loader

### Overview

Snowflake Loader consists of two independent applications:

* Snowplow Snowflake Transformer - Spark job responsible for transformning enriched events into Snowflake-compatible format
* Snowplow Snowflake Loader - CLI application responsible for loading Snowplow-compatible enriched events into Snowflake DB

Both applications communicate through DynamoDB table", "called processing manifest and maintaining pipeline state.

### Setup

#### DynamoDB

To use DynamoDB table as processing manifest you need to create table with partition key `RunId` with string type.
We will refer to table name as `$MANIFEST_TABLE`.

#### Snowflake

Snowplow data in Snowflake is stored in single fat table called `atomic.events`. This cannot be changed.

Initial `atomic.events` DDL for Snowflake can be found in 

#### Dataflow Runner

Dataflow Runner used to run Snowplow Snowflake Transformer Spark job on EMR cluster.

EMR Cluster has default configuration. Only `ec2.keyName` and `logUri` must be changed.
Everything else is optional.

```json
{
"schema": "iglu:com.snowplowanalytics.dataflowrunner/ClusterConfig/avro/1-1-0",
"data": {
 "name": "dataflow-runner - snowflake transformer",
 "logUri": "s3://cross-batch-test/logs/",
 "region": "us-east-1",
 "credentials": {
"accessKeyId": "env",
"secretAccessKey": "env"
 },
 "roles": {
"jobflow": "EMR_EC2_DefaultRole",
"service": "EMR_DefaultRole"
 },
 "ec2": {
"amiVersion": "5.5.0",
"keyName": "anton-engineering",
"location": {
"vpc": {
 "subnetId": null
}
},
"instances": {
"master": {
 "type": "m2.xlarge"
},
"core": {
 "type": "m2.xlarge",
 "count": 1
},
"task": {
 "type": "m1.medium",
 "count": 0,
 "bid": "0.015"
}
}
 },
 "tags": [ ],
 "bootstrapActionConfigs": [ ],
 "configurations": [
{
"classification": "core-site",
"properties": {
 "Io.file.buffer.size": "65536"
}
},
{
"classification": "mapred-site",
"properties": {
 "Mapreduce.user.classpath.first": "true"
}
},
{
"classification": "yarn-site",
"properties": {
 "yarn.resourcemanager.am.max-attempts": "1"
}
},
{
"classification": "spark",
"properties": {
 "maximizeResourceAllocation": "true"
}
}
 ],
 "applications": [ "Hadoop", ""Spark" ]
}
}
```

Step playbook contains more custom parts:

```json
{
"schema": "iglu:com.snowplowanalytics.dataflowrunner/PlaybookConfig/avro/1-0-1",
"data": {
 "region": "us-east-1",
 "credentials": {
"accessKeyId": "env",
"secretAccessKey": "env"
 },
 "steps": [
{
"type": "CUSTOM_JAR",
"name": "Snowflake Transformer",
"actionOnFailure": "CANCEL_AND_WAIT",
"jar": "command-runner.jar",
"arguments": [
 "spark-submit",
 "--deploy-mode",
 "cluster",
 "--class",
 "com.snowplowanalytics.snowflake.transformer.Main",

 "s3://snowplow-hosted-assets/4-storage/snowplow-snowflake-transformer/snowplow-snowflake-transformer-0.1.0-rc1.jar",

 "--input",
 "s3://cross-batch-test/r90/archive/enriched",

 "--output",
 "s3://cross-batch-test/snowflake/output",

 "--aws-access-key-id",
 "{{.awsAccessKeyId}}",

 "--aws-secret-access-key",
 "{{.awsSecretAccessKey}}",

 "--manifest-table",
 "snowflake-manifest"
]
}
 ],
 "tags": [ ]
}
}
```

```
./snowplow-snowflake-transformer-0.1-SNAPSHOT.jar \
--aws-access-key-id $AWS_KEY_ID \
--aws-secret-access-key $AWS_SECRET_KEY \
--transformer-output $TRANSFORMER_OUTPUT \
--manifest-table $PROCESS_MANIFEST \
--snowflake-user $USER \
--snowflake-password $PASSWORD \
--snowflake-account $SNOWPLOW \
--snowflake-warehouse SNOWPLOW_WH \
--snowflake-db SNOWPLOW_DB
```
