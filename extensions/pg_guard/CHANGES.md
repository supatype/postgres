# Changes from upstream

This project is derived from [supabase/supautils](https://github.com/supabase/supautils)
(Apache License 2.0) with the following modifications:

- Renamed extension from `supautils` to `pg_guard`
- Renamed all GUC parameters from `supautils.*` to `pg_guard.*`
- Replaced Nix-based build system with standard apt/PGXS build
- Replaced AWS S3 release pipeline with GitHub Releases
- Updated CI to build PG17 .deb packages for amd64 and arm64
- Custom script markers are filled in one pass, and `CREATE EXTENSION` refuses unexpected characters in names, schemas and versions
- The validator of a privileged role's foreign-data wrapper must be a C function
- A privileged role's wrapper on `postgres_fdw_handler` must use `postgres_fdw_validator`
- The role is restored when a custom script or the statement itself raises

Original authors: Steve Chavez, Bobbie Soedirgo (Supabase)
