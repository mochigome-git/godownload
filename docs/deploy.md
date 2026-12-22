# Automatic deploys

Every pull request is tested. A merge to `main` that changes the code updates the Lambda in
`dev`, checks `/health`, then updates `gim` and `gcl`. If `dev` fails, the other two are left alone.

To deploy by hand: Actions → CI → Run workflow, on `main`, and pick a target.

Only the code is updated. Environment variables, memory and timeout still come from
`template.yaml` through `make deploy`.

## Setup, once per target

Each target needs its own AWS account, with the function already in it. Until a target is set up, its
deploy is skipped.

1. Open AWS CloudShell in that account as an IAM admin, upload
   [scripts/setup-aws.sh](../scripts/setup-aws.sh) and run it with the target's name:

   ```bash
   bash setup-aws.sh dev     # or gim, gcl
   ```

   It creates the role `godownload-deploy`, which only this repository's environment of that
   name can use, and only to update and call this one function. It ends by printing the
   variables for step 2.

2. In GitHub, Settings → Environments → New environment, named `dev`, `gim` or `gcl`:
   - add the printed variables (`AWS_ACCOUNT_ID`, and `AWS_REGION` or `FUNCTION_NAME` when
     they differ from `ap-southeast-1` and `godownload`);
   - set Deployment branches to `main` only;
   - optionally add Required reviewers, so that each deploy waits for an approval.

## Undo a deploy

Revert the commit on `main`. The merge deploys the previous code again.
