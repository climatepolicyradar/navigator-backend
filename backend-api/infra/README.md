# Backend API server & bastion connecting to static infra

---

## Usage

To perform an initial deployment, run the following commands to setup the
developer environment:

```bash
    poetry install
    poetry run pulumi stack select staging
    poetry run pulumi preview
```

If you are using multiple AWS profiles locally, you can use the `AWS_PROFILE`
environment variable to select the profile you want to use.

Pulumi will use your `default` AWS profile if you don't set the `AWS_PROFILE`
environment variable.

```bash
    AWS_PROFILE=staging poetry run pulumi up
```

See [higher level docs](.././docs) for authentication & deployment workflow
