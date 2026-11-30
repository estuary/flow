"""Stage a directory for RocksDB's Cargo build script, which takes directory paths."""

def _sdk(ctx):
    sdk = ctx.actions.declare_directory(ctx.label.name)
    args = ctx.actions.args()
    args.add(sdk.path)
    args.add_all(ctx.files.archives)
    args.add_all(ctx.files.headers)
    ctx.actions.run_shell(
        inputs = ctx.files.archives + ctx.files.headers,
        outputs = [sdk],
        arguments = [args],
        command = """
set -eu
out=$1
shift
mkdir -p "$out/lib"
for file do
    case "$file" in
        *.a) cp "$file" "$out/lib/" ;;
        *) dest="$out/include/${file#*/include/}"
           mkdir -p "$(dirname "$dest")"
           cp "$file" "$dest" ;;
    esac
done
""",
    )
    return [DefaultInfo(files = depset([sdk]))]

rocks_sdk = rule(implementation = _sdk, attrs = {
    "archives": attr.label_list(allow_files = True),
    "headers": attr.label_list(allow_files = True),
})
