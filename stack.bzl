def _stack_impl(ctx):
    outputs = []
    for binary in ctx.files.binaries:
        out = ctx.actions.declare_file("stack-bin/" + binary.basename)
        ctx.actions.symlink(output = out, target_file = binary, is_executable = True)
        outputs.append(out)
    return [DefaultInfo(files = depset(outputs))]

stack_binaries = rule(implementation = _stack_impl, attrs = {"binaries": attr.label_list(allow_files = True)})
