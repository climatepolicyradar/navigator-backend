# RDS: Dumping and Restoring

## Introduction

This page contains several processes you can use to do the following operations:

### Connect to an Environment

You can use these instructions to connect to the RDS Postgresql database in any
of the supported environments in AWS:

- staging
- production
- labs
- sandbox

> **_NOTE:_** 📖 The instructions below use the staging environment as an
> example - please adapt to the relevant one.

Connect to the bastion for the environment you want by following this nav stack
connect flow or the example below:
[](https://github.com/climatepolicyradar/navigator-scripts/blob/main/docs/nav-stack-connect.md)

```bash
cd ~/work/navigator-backend/backend-api/infra # see 1
pulumi stack select staging # see 2
AWS_PROFILE=staging ../../navigator-scripts/nav-stack-connect.sh # see 3
# Tunnel using socat on the bastion
source /home/peter/.aws/staging_vars.sh # see 5
```

1. Start a new terminal, go to where you have cloned your `navigator-backend`
   github repo and cd into the `backend`folder
2. Change to select the pulumi `staging` stack
3. Run `nav-stack-connect.sh` (stored in the `navigator-scripts` github repo)
   - Ensure `AWS_PROFILE` is set to the relevant AWS env in your configuration.
4. Follow the instructions to complete the RDS tunnel to your local machine
   (i.e. run the `socat` command on the bastion)
5. Source the environment variables for staging using the command given to you
   in your terminal (which should look something like this
   `source /home/peter/.aws/staging_vars.sh` )

## Dumping

### Dumping a table

```bash
pg_dump --file "<file_path>" --table public.tablename $PGDATABASE
```

### Dumping a Database

Below is an example for production - please adapt to your needs

1. Follow the instructions to
   [Connect to an Environment](<(OBSOLETE)%20RDS%20Dumping%20and%20Restoring%2015f008117c7447ed8086e3db74eef451.md>)
2. Run the follow sequence of commands (changing values where appropriate)

```bash
pg_dump -d $PGDATABASE -f ~/Documents/dumps/prod_dump_YYYY_MM_DD.sql
```

Be aware of:

- The schema will be owned by `navigator_admin` so there needs to be this user
  in the destination database.
- This will also copy the `app_user` table - which will need its data deleting
  (see below)

## Restoring the Database (overwriting)

Below is an example of restoring your production dump to staging.

1. Follow the instructions to
   [Connect to an Environment](<(OBSOLETE)%20RDS%20Dumping%20and%20Restoring%2015f008117c7447ed8086e3db74eef451.md>)
2. Before continuing you will need to go to AWS console and go to the AppRunner
   section then “Pause” the backend, to prevent any database connections.
3. Drop the entire database (you may want to back it up first)

   ```bash
   psql postgres
   drop database navigator;
   create database navigator;
   \q
   ```

4. Restore the sql dump (this needs to be done via psql - not pg_restore):

   ```bash
   psql -f prod_dump_2023_03_20.sql
   ```

5. Remove any environment specific data:

   ```bash
   psql
   delete from app_user;
   \q
   ```

6. Go to AWS Console and “Resume” the backend.
7. ~~Run `initial_data` - this will restore the correct environment data for the
   database.~~

   ```bash
   ~~cd ~/work/navigator-backend/
   . nav-env.sh
   pyenv activate navigator
   source /home/peter/.aws/staging_vars.sh
   PYTHONPATH=$PWD python app/initial_data.py skip-wait~~
   ```

## Restoring the Database (new)

1. Follow the instructions to
   [Connect to an Environment](<(OBSOLETE)%20RDS%20Dumping%20and%20Restoring%2015f008117c7447ed8086e3db74eef451.md>)
2. Create the new database (please follow the convention `navigator_YYYY_MM_DD`)

   ```bash
   psql postgres
   create database navigator_2023_06_01;
   \q
   ```

3. Update your env var:

   ```bash
   export PGDATABASE=navigator_2023_06_01
   ```

4. Restore the sql dump (this needs to be done via psql - not pg_restore):

   ```bash
   psql -f prod_dump_2023_03_20.sql
   ```

5. Ensure any environment specific data is either removed or corrected.

   ```bash
   psql
   delete from app_user;
   \q
   ```

6. Submit a PR into the `navigator-backend` that updates the database the
   deployment points to - then redeploy to complete the switch.
