# The scoreboard's AWS account

What the scoreboard needs in AWS, as IAM policy templates. They are the policies in place in Lakeserve's account. Fill them in with `envsubst`:

```sh
export ACCOUNT_ID=123456789012 REGION=us-east-1 REPOSITORY=contrastdata/lakeserve \
  BUCKET=my-scoreboard-bucket SECURITY_GROUP_ID=sg-0123456789abcdef0
envsubst < role-trust.json > /tmp/role-trust.json
```

| Template | For | What it allows |
|---|---|---|
| `role-trust.json` | The role the workflows assume (`SCOREBOARD_ROLE`) | GitHub Actions of `REPOSITORY` on its branches and on its own pull requests. A pull request from a fork never gets a token, and Scoreboard PR runs on `main`. |
| `role-policy.json` | The same role | Describing instances, spot requests, images and subnets; starting `m8gd.2xlarge` or `m8gd.xlarge` instances tagged `Application=lakeserve-scoreboard` in the security group, tagging them as they start, terminating only instances so tagged; passing the two host roles below; and reading and writing the bucket. |
| `host-trust.json` | Both host roles | EC2. |
| `host-policy.json` | `lakeserve-scoreboard-host`: the host of a run of `main` or of a branch of this repository | Reading and writing the bucket. |
| `untrusted-host-policy.json` | `lakeserve-scoreboard-untrusted-host`: the host of a run of a pull request's build (Scoreboard PR) | Reading `data/` and `untrusted-runs/`, and writing only `untrusted-runs/`. Such a host runs code from outside, so it cannot touch the history, the last main that passed, the kept binaries, the tables or other runs. |

Each host role needs an instance profile of the same name. `SCOREBOARD_AWS` names the bucket, the
security group, the subnets, the hosts' image (an Ubuntu AMI for arm64 in the region) and instance
profile and, for Scoreboard PR, the untrusted instance profile:

```json
{"bucket": "...", "security_group": "sg-...", "subnets": ["subnet-...", "..."],
 "image": "ami-...", "instance_profile": "lakeserve-scoreboard-host",
 "untrusted_instance_profile": "lakeserve-scoreboard-untrusted-host"}
```

Keep `SCOREBOARD_ROLE` and `SCOREBOARD_AWS` as repository secrets: a log shows a variable's value
before it can be masked. The security group allows no inbound traffic. A host shuts itself down
after `watchdog_minutes` (`config.json`), whatever it runs.

In the repository's settings, also require approval before workflows run for outside
contributors (Actions, "Fork pull request workflows from outside collaborators"), so that a
first-time contributor's pull request does not build until a maintainer looks at it.
