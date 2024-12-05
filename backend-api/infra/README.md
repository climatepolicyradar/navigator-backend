# Backend API server & bastion connecting to static infra

---

## Usage

To perform an initial deployment, run the following commands to setup the
developer environment:

```bash
    poetry install
```

You can now either run pulumi from the poetry `virtualenv`:

```bash
    poetry shell
    pulumi preview
```

or via the run command:

```bash
    poetry run pulumi preview
```

[More about using Poetry's virtual environment here](https://python-poetry.org/docs/basic-usage/#using-your-virtual-environment).

See [higher level docs](.././docs) for authentication & deployment workflow
