# 0020. Alerts on failed runs

## Status

Accepted

## Date

2026-11-11

## Context

Issue #90. A failed Airflow task or Databricks job run is visible only to someone who opens the
Airflow UI or the Databricks workspace. The existing `on_failure_callback` in
`airflow/dags/ingestion_defaults.py` only writes an error line to the task log. Everything below
was checked on 2026-11-11.

### Facts

- F1. Bundle resource keys are the Jobs API create fields: "The REST API object's supported create
  request fields, expressed as YAML, are the resource's supported keys." A job's
  `email_notifications.on_failure` is "A list of email addresses to be notified when a run
  unsuccessfully completes", that is a run that ends with an `INTERNAL_ERROR` `life_cycle_state`
  or a `FAILED` or `TIMED_OUT` `result_state`.
- F2. Bundle variables are declared under the top-level `variables` mapping, are strings unless
  `type: complex`, are given values per target under `targets.<target>.variables`, and are
  referenced as `${var.<name>}`.
- F3. ntfy publishes with HTTP PUT or POST to `https://ntfy.sh/<topic>`, the message being the
  request body. The title is the `X-Title` header (aliases `Title`, `ti`, `t`), the priority the
  `X-Priority` header (aliases `Priority`, `prio`, `p`) with values 1 to 5, where 4 is `high`.
  "The topic is essentially a password", so it should not be easily guessable.
- F4. `apache-airflow-core` 3.3.2 lists `requests>=2.32.0,<3` in its `[project]` dependencies, so
  `requests` is importable in Airflow's own environment, where DAG code runs.
- F5. Airflow 3.3.2 task SDK (`execution_time/task_runner.py`): `RuntimeTaskInstance.log_url` is
  a property built from `[api] base_url` (fallback `http://localhost:8080/`), the DAG, run and
  task ids and `try_number`. `finalize()` runs `on_failure_callback` when the task ends `FAILED`,
  in the task process, and catches `Exception` from a callback, logging "Failed to run task
  callback".
- F6. `on_failure_callback` fires once a task has failed for good, after its last retry (ADR
  0007); `transform` tasks have 3 retries (`DEFAULT_ARGS`), and each attempt starts a new
  Databricks run (ADR 0013).
- F7. `databricks bundle validate -t dev -o json` (CLI v1.23.0, profile `energy-lakehouse`)
  resolves `email_notifications.on_failure` of all three jobs to the deploying user's email
  address, through `alert_email` set to `${workspace.current_user.userName}`.
- F8. In the Airflow 3.3.2 scheduler container, `RuntimeTaskInstance.model_fields` contains
  `try_number`, so the callback's `ti.try_number` exists at run time.
- F9. `make airflow-test` in the rebuilt image: 23 tests OK.
- F10. `send_alert(format_alert("alert_test", "manual", "manual__test", 1, None))`, run once with
  `python -c` in `airflow-scheduler` with the topic from its environment, published one message.
  The topic's JSON poll on the ntfy server returned it with the title "Airflow task failed" and a
  body starting `dag_id=alert_test`, `task_id=manual`. The ntfy web page did not show it live,
  because only the browser's own subscription shows messages there; delivery itself is shown by
  the poll.

## Decision

### 1. Databricks jobs: email on failure

`bronze-{target}`, `silver-{target}` and `gold-{target}` set `email_notifications.on_failure` to
`${var.alert_email}` (F1). The bundle variable `alert_email` gets its dev value from
`${workspace.current_user.userName}`, the deploying user, so no address is written into the
public repository. The address is not a secret. The variable holds that substitution (F7), so
the fallback, `${workspace.current_user.userName}` directly in each job's `on_failure`, is not
needed.

### 2. Airflow: ntfy from the existing failure callback

`log_failure` keeps its error log line and then POSTs a plain-text message to
`https://ntfy.sh/<topic>` (F3) with `X-Title: Airflow task failed` and `X-Priority: 4`.

- The body has one `key=value` line each for `dag_id`, `task_id`, `run_id`, `try_number` and, when
  the task instance has one, `log_url` (F5). No data values and no secrets.
- The topic comes from `ENERGY_LAKEHOUSE_NTFY_TOPIC`, set only in `airflow-scheduler`, where
  LocalExecutor runs tasks and their callbacks (ADR 0007). It is optional: Compose defaults it to
  empty, and an empty value logs a warning and sends nothing.
- The POST uses `requests` from Airflow's environment (F4), no new dependency, with a 10 s
  timeout. Any `requests.RequestException`, including a non-2xx response, is caught and logged
  with its type only, because the error text holds the URL and the URL holds the topic. A failed
  alert never raises out of the callback, whatever Airflow does with callback errors (F5).

This is an exception to architecture invariant 6 (environment-dependent values only in
`settings.py`): the topic is read by DAG code in Airflow's environment, which cannot import the
package (ADR 0007, decision 2), and the package never sees it.

### Alternatives rejected

- Airflow's SMTP email on failure: needs an SMTP server and its credentials in the stack.

## Consequences

- A failed Databricks run sends one email per Airflow attempt, so up to 4 emails for one failing
  `transform` task (F6), while ntfy fires once, after the last retry. Acceptable for dev.
- The ntfy topic is the only protection of the alert stream (F3): anyone who knows it can read and
  post to it. It is treated as low-sensitivity, because a message carries only run identity and a
  `localhost` log link, but the name is long and random and stays out of the repository.
- The alert depends on ntfy.sh being reachable from the laptop; when it is not, the only trace is
  a warning in the task log.
- A new topic value needs the scheduler container recreated, as for any Compose environment change.
- Verified: the resolved `on_failure` address (F7), `try_number` on the runtime task instance
  (F8), the DAG tests (F9) and delivery to ntfy.sh (F10). Not verified: an email arriving for a
  failed Databricks run, because no failure was triggered on purpose; the first real failure
  checks it, and this ADR is amended then.

## Sources

Checked 2026-11-11.

- https://docs.databricks.com/aws/en/dev-tools/bundles/resources (F1)
- https://docs.databricks.com/api/workspace/jobs/create, `email_notifications` (F1)
- https://docs.databricks.com/aws/en/dev-tools/bundles/reference, `variables` and
  `targets.<target>.variables` (F2)
- https://docs.ntfy.sh/publish/, read from its source
  https://github.com/binwiederhier/ntfy/blob/main/docs/publish.md (F3)
- https://github.com/apache/airflow/blob/3.3.2/airflow-core/pyproject.toml (F4)
- https://github.com/apache/airflow/blob/3.3.2/task-sdk/src/airflow/sdk/execution_time/task_runner.py
  (F5)
- Checks run by the maintainer on this machine: `databricks bundle validate -t dev -o json` (F7)
  and `RuntimeTaskInstance.model_fields` in the `airflow-scheduler` container (F8),
  `make airflow-test` (F9), the test notification and the topic's JSON poll (F10)
