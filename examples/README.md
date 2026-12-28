# Examples

A small order system on `openworkflow-redis`: two workers, the OpenWorkflow
dashboard, a cron job, PDF invoices and emails. Payments, inventory and
shipping are mocked; Redis, the workers, the PDFs and the emails are real.

## Run it

From the repository root:

```sh
docker compose up -d      # Redis (6399), Mailpit (1025, web UI on 8025)
npm install && npm run build
```

Then in this folder:

```sh
npm install
npm run dev               # two workers and the dashboard
```

- Dashboard: <http://localhost:3999>
- Emails the workflows send: <http://localhost:8025>
- Invoice PDFs: `out/`

`npm run worker` starts one more worker; start as many as you like
(`WORKER_NAME` and `WORKER_CONCURRENCY` are optional). `npm run dashboard`
starts only the dashboard.

## Start jobs

The cron job runs by itself every minute. Start the others from a second
terminal:

```sh
npm run trigger                     # list jobs
npm run trigger -- invoice          # start one and print its run id
npm run trigger -- order --wait     # start one and wait for its result
npm run trigger -- onboarding '{"name":"Grace","email":"grace@example.com"}'

npm run trigger -- big-order        # prints an order id and waits for approval
npm run trigger -- approve <orderId>          # or add --reject
```

JSON given after the job name is merged over the job's default input.

| Job          | Workflow            | What it shows                                                       |
| ------------ | ------------------- | ------------------------------------------------------------------- |
| (cron)       | `daily-digest`      | A schedule; several small steps; a child workflow                   |
| `digest`     | `daily-digest`      | The same workflow, started by hand                                  |
| `email`      | `send-email`        | A react-email template rendered and sent over SMTP                  |
| `invoice`    | `invoice-pdf`       | A PDF built with pdf-lib, saved to `out/`, emailed as an attachment |
| `onboarding` | `onboarding`        | Two emails with a durable 30 s sleep between them                   |
| `order`      | `order-fulfillment` | A flaky payment retried with backoff; two child workflows           |
| `big-order`  | `order-fulfillment` | The same, but it first waits for a person's approval signal         |

## Where things are

- [src/backend.ts](src/backend.ts): the Redis connection and backend options
  (`claimWaitMs`, chunking for large payloads, retention).
- [src/worker.ts](src/worker.ts): one worker process.
- [src/trigger.ts](src/trigger.ts): starts runs and sends the approval signal.
  In an application this would be an HTTP handler or a queue consumer; it
  needs only the workflow spec, not the worker.
- [src/workflows/](src/workflows): the workflows.
- [src/emails/](src/emails): react-email templates.
- [src/mocks.ts](src/mocks.ts): the pretend order, payment and shipping
  systems.
- [openworkflow.config.ts](openworkflow.config.ts): tells the dashboard which
  backend to read.

## Things to try

- Stop a worker with Ctrl-C while `onboarding` is sleeping. The other worker
  sends the second email.
- Start `order` and watch `charge-card` fail twice and then succeed in the
  dashboard.
- Start `big-order` and leave it. It holds no worker while it waits, and
  resumes the moment you approve it.

## Notes

- The package is linked from the parent folder (`file:..`), so run
  `npm run build` in the root after changing the backend.
- The invoice step writes the PDF to disk and returns its path. Workflow state
  lives in Redis memory, so keep files in file or object storage and put only
  a reference in step outputs.
- The dashboard script passes `--no-telemetry`; the OpenWorkflow CLI otherwise
  reports usage to its authors.
- The dashboard package targets OpenWorkflow 0.11 and this backend targets
  0.12. Listing and inspecting runs works; other dashboard actions were not
  tested here.
