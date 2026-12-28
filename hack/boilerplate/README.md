# License headers

Edit only `boilerplate.txt` to update the license text. The goheader linter
reads it directly. Run `make lint` to check Go headers in the main module
and `make lint-fix` to fix them alongside other lint issues.

Run `make boilerplate` to generate both headers in `$(LOCALBIN)` (default `bin/`).

- `make generate` runs `make boilerplate` automatically and uses `boilerplate.go.txt` for generated Go files.
- Copy `boilerplate.sh.txt` into shell scripts, Dockerfiles, and Makefiles as needed.
