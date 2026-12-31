# Storage Migrations, Backup, and Restore

## Migrations
- Storage backends use a versioned migration framework in `runtime/internal/storage/migrate/`.
- The framework tracks applied versions in a `schema_migrations` table and applies pending migrations transactionally where possible.
- If the database schema version is newer than the binary supports, startup is refused with an error (do not downgrade).
- Migrations run during backend initialization before the store is returned/pinged.

## SQLite
- Default location: `~/.local/share/xiron/xiron-engine.db` (or configured data dir/path).
- Backup: copy the database file while the store is closed, or use SQLite's backup mechanism. For a live database, ensure no active writes or copy the WAL-consistent snapshot.
- Restore: replace the database file with a backup copy and ensure correct permissions.

## PostgreSQL
- Configure via `XIRON_DATABASE_URL` or `--storage-dsn`. The legacy `XIRON_DATABASE_URL` remains a fallback when the Xiron variable is unset. DSNs must not be logged.
- Backup: use `pg_dump` (e.g. `pg_dump -Fc $XIRON_DATABASE_URL > backup.dump`).
- Restore: use `pg_restore` to a prepared database.
- The `schema_migrations` table tracks versions; migrations are applied on startup.

## Upgrade path from existing SQLite databases
Existing SQLite databases created before the versioned migration framework are compatible: migration v1 uses `CREATE TABLE IF NOT EXISTS` and the framework will record it in `schema_migrations` on first run.


## Xiron runtime paths

Xiron Engine stores its SQLite database at `~/.local/share/xiron/xiron-engine.db`. Executor artifacts are stored under `~/.xiron/executors`. Global configuration is read from `~/.config/xiron/config.yaml`; project state is stored under `.xiron/`.

Runtime and client configuration uses only the `XIRON_*` environment namespace. Legacy environment variables, directories, and token-file aliases are not supported. Configure the Xiron paths and credentials explicitly when deploying a new version.
