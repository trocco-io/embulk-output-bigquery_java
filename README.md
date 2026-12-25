# embulk-output-bigquery_java

[Embulk](https://github.com/embulk/embulk/) output plugin to load/insert data into [Google BigQuery](https://cloud.google.com/bigquery/) using [direct insert](https://cloud.google.com/bigquery/loading-data-into-bigquery#loaddatapostrequest)

## Overview

This plugin is targeting Java version of [embulk-output-bigquery](https://github.com/embulk/embulk-output-bigquery) and some additional functions. Most of features are not implemented right row. You should use jruby version for stable transfer.

load data into Google BigQuery as batch jobs for big amount of data
https://developers.google.com/bigquery/loading-data-into-bigquery

* **Plugin type**: output
* **Resume supported**: no
* **Cleanup supported**: no
* **Dynamic table creating**: yes

### NOT IMPLEMENTED
* insert data over streaming inserts
  * for continuous real-time insertions
  * Please use other product, like [fluent-plugin-bigquery](https://github.com/kaizenplatform/fluent-plugin-bigquery)
  * https://developers.google.com/bigquery/streaming-data-into-bigquery#usecases

Current version of this plugin supports Google API with Service Account Authentication, but does not support
OAuth flow for installed applications.

## Difference to [embulk-output-bigquery](https://github.com/embulk/embulk-output-bigquery)
- before_load: SQL query might be executed before loading to the table
- column_options.description: add description in Bigquery field

## Configuration

Under construction

#### Original options

| name     (x) is unsupported                            | type        | required?  | default                  | description            |
|:-------------------------------------|:------------|:-----------|:-------------------------|:-----------------------|
|  mode (replace, append, merge, delete_in_advance, append_direct are supported) | string      | optional   | "append"                 | See [Mode](#mode)      |
|  auth_method (service_account, workload_identity_federation are supported)| string      | optional   | "application\_default"   | See [Authentication](#authentication) |
|  json_keyfile                        | string      | optional   |                          | keyfile path or `content` |
|  workload_identity_federation        | hash        | optional   |                          | Workload Identity Federation config. See below |
|  project  (x)                           | string      | required unless service\_account's `json_keyfile` is given. | | project\_id |
|  dataset                             | string      | required   |                          | dataset |
|  location                            | string      | optional   | nil                      | geographic location of dataset. See [Location](#location) |
|  table                               | string      | required   |                          | table name (see [Table id formatting](#table-id-formatting) for strftime support), or table name with a partition decorator such as `table_name$20160929` |
|  auto_create_dataset                 | boolean     | optional   | false                    | automatically create dataset |
|  auto_create_table                   | boolean     | optional   | true                     | `false` is available only for `append_direct` mode. Other modes require `true`. See [Dynamic Table Creating](#dynamic-table-creating) and [Time Partitioning](#time-partitioning) |
|  schema_file   (x)                      | string      | optional   |                          | /path/to/schema.json |
|  template_table                      | string      | optional   |                          | template table name. The policy tags of its columns are not copied. See [Dynamic Table Creating](#dynamic-table-creating) |
|  job_status_max_polling_time         | int         | optional   | 3600 sec                 | Max job status polling time |
|  job_status_polling_interval         | int         | optional   | 10 sec                   | Job status polling interval |
|  is_skip_job_result_check            | boolean     | optional   | false                    | Skip waiting Load job finishes. Available for append, or delete_in_advance mode |
|  with_rehearsal  (x)                    | boolean     | optional   | false                    | Load `rehearsal_counts` records as a rehearsal. Rehearsal loads into REHEARSAL temporary table, and delete finally. You may use this option to investigate data errors as early stage as possible |
|  rehearsal_counts  (x)                  | integer     | optional   | 1000                     | Specify number of records to load in a rehearsal |
|  abort_on_error                      | boolean     | optional   | true if max_bad_records is 0, otherwise false | Raise an error if number of input rows and number of output rows does not match |
|  column_options  (not fully supported)                    | hash        | optional   |                          | See [Column Options](#column-options) |
|  default_timezone                    | string      | optional   | UTC                      | |
|  default_timestamp_format            | string      | optional   | %Y-%m-%d %H:%M:%S.%6N    | |
|  payload_column  (x)                    | string      | optional   | nil                      | See [Formatter Performance Issue](#formatter-performance-issue) |
|  payload_column_index  (x)               | integer     | optional   | nil                      | See [Formatter Performance Issue](#formatter-performance-issue) |
|  gcs_bucket   (x)                       | string      | optional   | nil                      | See [GCS Bucket](#gcs-bucket) |
|  auto_create_gcs_bucket (x)              | boolean     | optional   | false                    | See [GCS Bucket](#gcs-bucket) |
|  progress_log_interval  (x)            | float       | optional   | nil (Disabled)           | Progress log interval. The progress log is disabled by nil (default). NOTE: This option may be removed in a future because a filter plugin can achieve the same goal |
|  before_load          | string       | optional   | nil            |  if set, this SQL will be executed before loading all records in append mode. In replace mode, SQL is not executed. |
|  retain_column_descriptions          | boolean     | optional   | false                    | In case of replace mode, the column's descriptions are taken over. |
|  retain_column_policy_tags          | boolean     | optional   | false                    | In case of replace mode, the table policy tags are taken over. |


Client or request options

| name                                 | type        | required?  | default                  | description            |
|:-------------------------------------|:------------|:-----------|:-------------------------|:-----------------------|
|  open_timeout_sec                    | integer     | optional   | 300                      | Seconds to wait for the connection to open. 0 means no timeout, as in the ruby plugin |
|  send_timeout_sec                    | integer     | optional   | 300                      | Seconds to wait to send a request. The underlying HTTP transport has no timeout for the send phase itself, so this value is added onto `read_timeout_sec` instead for config compatibility with the ruby plugin. This is expected to change to something based on the java library's own settings in the future |
|  read_timeout_sec                    | integer     | optional   | 300                      | Seconds to wait to read a response. The effective timeout applied is `read_timeout_sec + send_timeout_sec`; when that sum is 0 there is no timeout, as in the ruby plugin. See `send_timeout_sec` |
|  timeout_sec                         | integer     | optional   | nil                      | Deprecated. Used as `read_timeout_sec` when that is not set, for config compatibility with the ruby plugin |
|  retries                            | integer     | optional   | 5                        | Number of retries. Used for both individual BigQuery API call retries and job-level retries (a fresh job resubmission after a completed-but-errored job), matching the ruby plugin's behavior of using the same value for both |
|  retry_initial_delay_sec             | integer     | optional   | 1                        | Initial backoff before retrying a failed BigQuery API call (seconds). Same as the library default. Delays are applied as configured, without the library's random jitter |
|  retry_max_delay_sec                 | integer     | optional   | 32                       | Maximum backoff between API call retries (seconds). Same as the library default. See `retry_initial_delay_sec` |
|  retry_delay_multiplier              | float       | optional   | 2.0                      | Backoff multiplier between API call retries. Same as the library default |
|  retry_total_timeout_sec             | integer     | optional   | 86400                    | Wall-clock budget for API call retries (seconds). Defaults to 1 day rather than the library's 50 seconds, so that `retries` is the effective limit. The ruby plugin's HTTP client library applies a fixed 15 minute cap instead |
|  job_retry_initial_wait_sec          | integer     | optional   | 2                        | Initial wait before resubmitting a completed-but-errored load/copy/query job (seconds) |
|  job_retry_max_wait_sec              | integer     | optional   | 10                       | Maximum wait between job-level retries (seconds) |
|  application_name   (x)                  | string      | optional   | "Embulk BigQuery plugin" | User-Agent |
|  sdk_log_level      (x)                 | string      | optional   | nil (WARN)               | Log level of google api client library |

The `retry_*` / `job_retry_*` options above are java-only additions; the ruby plugin has no equivalent. Its API call retries are backed off by its HTTP client library (1s initial delay doubling up to 60s, randomized by +/-50%, with a fixed 15 minute wall-clock cap), and its job-level retries resubmit immediately.


Options for intermediate local files

| name                                 | type        | required?  | default                  | description            |
|:-------------------------------------|:------------|:-----------|:-------------------------|:-----------------------|
|  path_prefix                         | string      | optional   |                          | Path prefix of local files such as "/tmp/prefix_". Default randomly generates with [tempfile](http://ruby-doc.org/stdlib-2.2.3/libdoc/tempfile/rdoc/Tempfile.html) |
|  sequence_format   (x)                  | string      | optional   | .%d.%d                   | Sequence format for pid, thread id |
|  file_ext                            | string      | optional   |                          | The file extension of local files such as ".csv.gz" ".json.gz". Default automatically generates from `source_format` and `compression`|
|  skip_file_generation (x)                | boolean     | optional   |                          | Load already generated local files into BigQuery if available. Specify correct path_prefix and file_ext. |
|  delete_from_local_when_job_end      | boolean     | optional   | true                     | If set to true, delete generate local files when job is end |
|  compression                         | string      | optional   | "NONE"                   | Compression of local files (`GZIP` or `NONE`) |

`source_format` is also used to determine formatter (csv or jsonl).

#### Same options of bq command-line tools or BigQuery job's property

Following options are same as [bq command-line tools](https://cloud.google.com/bigquery/bq-command-line-tool#creatingtablefromfile) or BigQuery [job's property](https://cloud.google.com/bigquery/docs/reference/v2/jobs#resource).

| name                              | type     | required? | default | description            |
|:----------------------------------|:---------|:----------|:--------|:-----------------------|
|  source_format   (jsonl is available)                 | string   | required  | "CSV"   |   File type (`NEWLINE_DELIMITED_JSON` or `CSV`) |
|  max_bad_records                  | int      | optional  | 0       | |
|  field_delimiter  (x)                | char     | optional  | ","     | |
|  encoding         (x)                | string   | optional  | "UTF-8" | `UTF-8` or `ISO-8859-1` |
|  ignore_unknown_values (x)            | boolean  | optional  | false   | |
|  allow_quoted_newlines  (x)          | boolean  | optional  | false   | Set true, if data contains newline characters. It may cause slow procsssing |
|  time_partitioning                | hash     | optional  | `{"type":"DAY"}` if `table` parameter has a partition decorator, otherwise nil | See [Time Partitioning](#time-partitioning) |
|  time_partitioning.type           | string   | required  | nil     | `HOUR`, `DAY`, `MONTH` or `YEAR`. Any other value is a configuration error. |
|  time_partitioning.expiration_ms   | int      | optional  | nil     | Number of milliseconds for which to keep the storage for a partition. |
|  time_partitioning.field        | string   | optional  | nil     | `DATE` or `TIMESTAMP` column used for partitioning |
|  clustering     (x)                   | hash     | optional  | nil     | Currently, clustering is supported for partitioned tables, so must be used with `time_partitioning` option. See [clustered tables](https://cloud.google.com/bigquery/docs/clustered-tables) |
|  clustering.fields  (x)               | array    | required  | nil     | One or more fields on which data should be clustered. The order of the specified columns determines the sort order of the data. |
|  schema_update_options  (x)           | array    | optional  | nil     | (Experimental) List of `ALLOW_FIELD_ADDITION` or `ALLOW_FIELD_RELAXATION` or both. See [jobs#configuration.load.schemaUpdateOptions](https://cloud.google.com/bigquery/docs/reference/v2/jobs#configuration.load.schemaUpdateOptions). NOTE for the current status: `schema_update_options` does not work for `copy` job, that is, is not effective for most of modes such as `append`, `replace` and `replace_backup`. `delete_in_advance` deletes origin table so does not need to update schema. Only `append_direct` can utilize schema update. |


### Mode

5 modes are provided. `replace_backup` is not supported yet.

##### append

1. Load to temporary table (Create and WRITE_APPEND in parallel)
2. Copy temporary table to destination table (or partition). (WRITE_APPEND)

##### append_direct

1. Insert data into existing table (or partition) directly. (WRITE_APPEND in parallel)

This is not transactional, i.e., if fails, the target table could have some rows inserted.

##### replace

1. Load to temporary table (Create and WRITE_APPEND in parallel)
2. Copy temporary table to destination table (or partition). (WRITE_TRUNCATE)

NOTE: BigQuery does not support replacing (actually, copying into) a non-partitioned table with a paritioned table atomically. You must once delete the non-partitioned table, otherwise, you get `Incompatible table partitioning specification when copying to the column partitioned table` error.

##### delete_in_advance

1. Delete destination table (or partition), if it exists.
2. Load to destination table (or partition).

This is not transactional either: the data is loaded straight into the destination table in parallel, so if a load fails, the table is left recreated with the rows of the loads that did succeed.

With a partition decorator on `table` (such as `table_name$20160929`), only that partition is deleted.
The table is created if it does not exist.

##### merge

1. Load to temporary table (Create and WRITE_APPEND in parallel)
2. Merge temporary table to destination table (or partition). (Use query job instead of copy job)

### Table id formatting

`table` accepts a [Time#strftime](https://docs.ruby-lang.org/en/2.6.0/Time.html#method-i-strftime)
format to construct table ids (via [embulk-util-timestamp](https://github.com/embulk/embulk-util-timestamp)'s
legacy Embulk-style formatter, which reimplements ruby's strftime rather than the C library's).
Table ids are formatted at runtime using the local time of the embulk server.

For example, with the configuration below,
data is inserted into tables `table_20150503`, `table_20150504` and so on.

```yaml
out:
  type: bigquery_java
  table: table_%Y%m%d
```

### Workload Identity Federation

Workload Identity Federation allows authentication using AWS credentials to access Google Cloud resources.

| name                                 | type        | required?  | default           | description            |
|:-------------------------------------|:------------|:-----------|:------------------|:-----------------------|
| workload_identity_federation.config | string | required   |                   | Path to the Workload Identity Federation JSON config file |
| workload_identity_federation.aws_access_key_id | string | required |                | AWS Access Key ID |
| workload_identity_federation.aws_secret_access_key | string | required |            | AWS Secret Access Key |
| workload_identity_federation.aws_session_token | string | optional |                | AWS Session Token (for temporary credentials) |
| workload_identity_federation.aws_region | string | optional   | "ap-northeast-1"  | AWS Region |

Example)

```yaml
out:
  type: bigquery_java
  auth_method: workload_identity_federation
  workload_identity_federation:
    config: /path/to/workload-identity-federation-config.json
    aws_access_key_id: AKIAXXXXXXXXXXXXXXXX
    aws_secret_access_key: xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
    # aws_session_token: xxxxxxxx  # optional, for temporary credentials
    aws_region: ap-northeast-1
  project: my-project
  dataset: my_dataset
  table: my_table
  source_format: NEWLINE_DELIMITED_JSON
```

The `config` should contain the Workload Identity Federation configuration from Google Cloud.

#### Service Account Impersonation (recommended)

Use a service account to access BigQuery. The federated identity impersonates a service account that has the necessary permissions.

```json
{
  "universe_domain": "googleapis.com",
  "type": "external_account",
  "audience": "//iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL_ID/providers/PROVIDER_ID",
  "subject_token_type": "urn:ietf:params:aws:token-type:aws4_request",
  "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/SERVICE_ACCOUNT@PROJECT.iam.gserviceaccount.com:generateAccessToken",
  "token_url": "https://sts.googleapis.com/v1/token",
  "credential_source": {
    "environment_id": "aws1",
    "region_url": "http://169.254.169.254/latest/meta-data/placement/availability-zone",
    "url": "http://169.254.169.254/latest/meta-data/iam/security-credentials",
    "regional_cred_verification_url": "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
  }
}
```

#### Direct Resource Access

Access BigQuery directly without service account impersonation. Omit `service_account_impersonation_url` from the config file. You must grant IAM permissions directly to the federated principal.

```json
{
  "universe_domain": "googleapis.com",
  "type": "external_account",
  "audience": "//iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL_ID/providers/PROVIDER_ID",
  "subject_token_type": "urn:ietf:params:aws:token-type:aws4_request",
  "token_url": "https://sts.googleapis.com/v1/token",
  "credential_source": {
    "environment_id": "aws1",
    "region_url": "http://169.254.169.254/latest/meta-data/placement/availability-zone",
    "url": "http://169.254.169.254/latest/meta-data/iam/security-credentials",
    "regional_cred_verification_url": "https://sts.{region}.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15"
  }
}
```

To use direct resource access, grant BigQuery permissions to the federated principal:

```
principal://iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL_ID/subject/SUBJECT
```

### Column Options (NOT fully supported)

Column options are used to aid guessing BigQuery schema, or to define conversion of values:

- **column_options**: advanced: an array of options for columns
  - **name**: column name
  - **type**: BigQuery type such as `BOOLEAN`, `INTEGER`, `FLOAT`, `STRING`, `TIMESTAMP`, `DATETIME`, `DATE`, `RECORD`, `JSON`, and `NUMERIC`. See belows for supported conversion type.
    - boolean (x):   `BOOLEAN`, `STRING` (default: `BOOLEAN`)
    - long (x):      `BOOLEAN`, `INTEGER`, `FLOAT`, `STRING`, `TIMESTAMP` (default: `INTEGER`)
    - double (x):    `INTEGER`, `FLOAT`, `STRING`, `TIMESTAMP` (default: `FLOAT`)
    - string:    `BOOLEAN`, `INTEGER`, `FLOAT`, `STRING`, `TIMESTAMP`, `DATETIME`, `DATE`, `RECORD` (default: `STRING`)
    - timestamp (x): `INTEGER`, `FLOAT`, `STRING`, `TIMESTAMP`, `DATETIME`, `DATE` (default: `TIMESTAMP`). `INTEGER`/`FLOAT` output epoch seconds (not milliseconds)
    - json (x):      `STRING`,  `RECORD`, `JSON` (default: `STRING`)
    - numeric (x): `STRING`
  - **mode**: BigQuery mode such as `NULLABLE`, `REQUIRED`, and `REPEATED` (string, default: `NULLABLE`)
  - **fields (x) **: Describes the nested schema fields if the type property is set to RECORD. Please note that this is **required** for `RECORD` column.
  - **timestamp_format**: timestamp format to convert into/from `timestamp` (string, default is `default_timestamp_format`)
    - A pattern that is used but can't build (a `java:` pattern with an unknown letter) fails the run at the start.
    - So does a `java:` pattern with a zone name letter (`VV`, `z`), which embulk can neither read nor write with here.
  - **timezone**: timezone to convert into/from `timestamp`, `date` (string, default is `default_timezone`).
    - What the ruby plugin takes, with one addition.
    - An offset: `+09:00`, `+0900`, `+09`.
    - A region name with a `/`: `Asia/Tokyo`.
    - One of ruby's `Time::ZoneOffset` abbreviations: `UTC`, `PDT` (as `-07:00`).
    - The addition: a name the ruby plugin refuses (`JST`) is read as embulk's own zone table reads it, as before.
    - A name neither knows fails the run before anything is read.
    - The offset of a named zone is the zone's at the run's start, for every value of the run.
    - That is so for a `string` read as `TIMESTAMP` and a `timestamp` written as `DATE`, `DATETIME` or `STRING`.
    - A `string` column converted to `TIMESTAMP`, `DATETIME` or `DATE` is read as the ruby plugin reads it:
      - `Time.strptime(value, timestamp_format)` for a `TIMESTAMP` or a `DATETIME`, `Time.parse(value)` for a `DATE`.
      - Both are ports of the ruby plugin's own runtime (JRuby 9.1's `time.rb` and `date/format.rb`), tested against it.
      - The date and time are taken as written; an offset in the input (`%z`, `%Z`) is replaced by `timezone`.
      - So `2020/05/01 23:00:00 +0000` with `timezone: Asia/Tokyo` becomes `2020-05-01 23:00:00.000000 +09:00`.
      - What the input leaves unread (a year, a date, a zone ruby doesn't know) is the current local time's.
      - A `DATE` is read as `Time.parse` reads it, `timestamp_format` not looked at, with ruby's shapes and quirks.
      - `01/05/2020` is the 1st of May, `2020-02-30` the 1st of March, `12/25/2020` an error, `2020-05/01` the year -5.
      - A `ruby:` pattern is read the same way.
      - A `java:` pattern is read as embulk reads it: a missing date or time is 1970-01-01 00:00, not the current time.
      - Where this port is not ruby, on purpose:
        - `%Z` in an output `timestamp_format` is the offset (`+09:00`); ruby writes nothing there for a named zone.
        - `%Q` keeps its milliseconds as they are (`.123000`), where JRuby's float arithmetic makes `.123999` of them.
        - A number too large for 64 bits is a value error at once; ruby fails on it later, in `Time`.
        - A fraction of seven or more digits keeps its first six (`.9999999` is `.999999`), not JRuby's `01.000999`.
        - A year beyond about 290 million is read as it is; ruby fails on it.
        - A time before 1970 with digits below the millisecond is kept as written; JRuby adds a millisecond to it.
        - `%Y` (or `%N`, `%L`) right before a composite such as `%T` reads differently: `202010:30:15` is an error.
        - A letter or a digit right after `%p` is read (`PM03:04:05`); ruby refuses it.
          These two are embulk's own port of `Date._strptime`, which the patterns are read with.
        - An offset beyond `±18:00` or with minutes of 60 or more (`+19:00`, `+09:75`) is refused, where ruby takes it.
          As a `timezone` it fails the transaction; in a value (`%z`, a `DATE`) it is a value error.
  - **description**: Description for BigQuery field
  - **scale**: optional, [scale](https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types?hl=ja#decimal_types) for numeric column (long, default is 9).
- **default_timestamp_format**: default timestamp format for column_options (string, default is "%Y-%m-%d %H:%M:%S.%6N")
- **default_timezone**: default timezone for column_options (string, default is "UTC")

Note for users upgrading from earlier versions of this plugin: `timestamp` columns written as `STRING` without an explicit `timestamp_format` used to include a timezone offset (`%Y-%m-%d %H:%M:%S.%6N %:z`). To keep that output, set `default_timestamp_format: "%Y-%m-%d %H:%M:%S.%6N %:z"`. `timestamp` columns written as `INTEGER`/`FLOAT` used to be epoch milliseconds and are now epoch seconds; there is no option to restore milliseconds, so downstream queries such as `TIMESTAMP_MILLIS(col)` must be changed to `TIMESTAMP_SECONDS(col)`.

From this version a `string` column converted to `TIMESTAMP`, `DATETIME` or `DATE` is read as the ruby plugin reads it.
Loaded data changes in these ways for a configuration that ran before.
A value with its own offset keeps its date and time as written and only has the offset replaced by `timezone`.
A `DATE` is read as `Time.parse` reads it, `timestamp_format` not looked at: `12/25/2020` with `%m/%d/%Y` is an error.
`05/01/2020` with that pattern loads as 2020-01-05 without an error: only a day above 12 fails.
A `DATE` that BigQuery refused as it was written can load now, so a job that failed on one may succeed.
That is `2020/05/01`, `20200501`, a date with a time after it (cut to the date), and `2020-02-30` as 2020-03-01.
`PDT`, `EDT`, `CDT` and `MDT` as a `timezone` are the daylight offsets, as in ruby's table (`PDT` is `-07:00`).
A `timestamp` column written as `DATE`, `DATETIME` or `STRING` takes the zone's offset at the run's start.
In a zone with daylight saving time, a value across a change is an hour off, so a `DATE` near midnight can move a day.
A `string` column converted to `TIMESTAMP` takes that offset too, where it took the zone's offset at the value's time.
A value read with `%s` or `%Q` is that moment's date and time in the server's local zone, with `timezone`'s offset.
So its instant moves by the difference of the two zones (none when the server's zone is the `timezone`).
A nested `RECORD` field's time value the pattern can't read fails the run; the value used to be passed through.
A nested value that is not a JSON string (a number, an object) is an error too; a number used to be read as its digits.
`%Z` in an output `timestamp_format` is written as the offset (`+09:00`), not the zone's name (`JST`).
A `java:` output pattern with a zone name letter (`VV`, `z`) is refused: there is no name to write from a fixed offset.
A `timestamp_format` that reads no field of a time (`%Z` alone) is refused up front; ruby fails on the first value.
A day of the year or a week (`%j`, `%U`, `%W`) is read and dropped with no error: `2020-123` with `%Y-%j` is 2020-01-01.

A `string` column converted to `INTEGER`, `FLOAT`, `NUMERIC` or `BOOLEAN` is read as the ruby plugin reads it too.
That is with ruby's `Integer()`, `Float()` and `BigDecimal()`, and `true` or `false` in lower case only.
Loaded data can change for a configuration that ran before: an `INTEGER` with a leading zero is octal (`010` is 8).
A `NUMERIC` that is not a number (`abc`, an empty text) is 0 where it failed the run, so check such a column.

Example)

```yaml
out:
  type: bigquery
  auto_create_table: true
  column_options:
    - {name: date, type: STRING, timestamp_format: %Y-%m-%d, timezone: "Asia/Tokyo"}
    - name: json_column
      type: RECORD
      fields:
        - {name: key1, type: STRING}
        - {name: key2, type: STRING}
```

## Build

```
$ ./gradlew gem  # -t to watch change of files and rebuild continuously
```

### Develop

```
$ embulk run config.yml -L PATH/embulk-output-bigquery_java/build/gemContents/
```

## TEST


```
$ ./gradlew test
```

Real bigquery connection tests are normally disabled. To enable them, set the EMBULK_OUTPUT_BIGQUERY_TEST_CONFIG environment variable to config.yml path.

```
$ EMBULK_OUTPUT_BIGQUERY_TEST_CONFIG="example/test.yml" ./gradlew test # Create example/test.yml based on example/test.yml.example
```

### test_host (internal, test-only)

`test_host` is an internal, undocumented-for-users config option used by this plugin's own test suite (`TestBigqueryClientWithMockServer`, `TestBigqueryJavaOutputPluginWithMockServer`) to redirect all BigQuery API calls to a local `MockWebServer` instead of the real BigQuery API, and to bypass credential setup entirely (`NoCredentials`). It is not intended for use outside of tests, and is a no-op unless the `TEST_HOST_ENABLED` environment variable is also set to `true` (as the `test` task in `build.gradle` does), so a plugin config alone can't redirect a real embulk run at an arbitrary host.

When set, the resumable upload session that `BigqueryClient#load()` streams the file through is redirected to `test_host` as well: `google-cloud-bigquery:2.14.0` hardcodes the real `googleapis.com` host for the request that opens that session (`HttpBigQueryRpc#open()`), so `TestHostBigQueryRpc` overrides just that method to use the configured host, the way newer library versions do. Everything else about the upload, including the chunk `PUT`s and the library's own retries, is the real code path, so tests can observe the load job request, the uploaded bytes, and upload failures through `MockWebServer`. The chunk size `load()` uploads with (`BigqueryClient#uploadChunkSizeFor()`) copies the same version's chunk arithmetic too, and the mock-server tests check it through the `Content-Range` of each chunk `PUT`; re-check both on a library bump.
