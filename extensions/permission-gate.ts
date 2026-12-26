// Bundled pi extension: tool permission gate for pi-acp-rust.
// Original code for this project. Scope via PI_ACP_RUST_APPROVAL:
//   off      -> never ask
//   mutating -> ask unless the tool is read-only (default)
//   all      -> ask for every tool
// The confirm title/message carry the tool name plus command/path so the
// ACP client can show exactly what is about to run. Timeout/cancel = deny.

const READ_ONLY = new Set(["read", "grep", "find", "ls", "glob", "search"]);

function detail(toolName: string, input: any): string {
  const v =
    input?.command ?? input?.path ?? input?.file_path ?? input?.pattern ?? input?.query ?? "";
  return typeof v === "string" && v ? `${toolName}: ${v}` : toolName;
}

export default function (pi: any) {
  const scope = (process.env.PI_ACP_RUST_APPROVAL || "mutating").toLowerCase();
  if (scope === "off") return;
  pi.on("tool_call", async (event: any, ctx: any) => {
    const toolName: string = event.toolName ?? event.tool ?? "tool";
    if (scope === "mutating" && READ_ONLY.has(toolName)) return undefined;
    const what = detail(toolName, event.input ?? event.args ?? {});
    const ok = await ctx.ui.confirm(`Allow ${what}?`, what);
    if (!ok) {
      return { block: true, reason: `Denied by user: ${what}` };
    }
    return undefined;
  });
}
