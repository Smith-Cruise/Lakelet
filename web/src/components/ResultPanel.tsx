import { CircleAlert, CircleCheck, Download, LoaderCircle, Waves } from "lucide-react";
import { TableView } from "./TableView";
import { downloadCsv } from "../lib/csv";
import { useApp } from "../store";
import { ROW_LIMIT } from "../flight/client";

const panelMessages = {
  idle: "Ready when you are",
  running: "Running…",
  done: "Statement executed successfully",
};

export function ResultPanel() {
  const run = useApp((state) => state.run);
  const result = run.result;
  const showTable = run.status === "done" && result && result.columns.length > 0;
  const PanelIcon = run.status === "done" ? CircleCheck : Waves;

  return (
    <section className="flex h-full min-h-0 flex-col">
      <div className="flex h-[38px] shrink-0 items-center gap-3 border-b border-line bg-accent-bg px-3">
        <h2 className="m-0 text-[12px] font-semibold text-fg">
          Results
        </h2>
        <div className="flex-1" />
        <Status />
        {showTable ? (
          <button
            type="button"
            onClick={() => downloadCsv(result)}
            className="flex h-6 items-center gap-1.5 border border-line px-2 font-mono text-[10px] font-bold tracking-[.12em] text-fg-muted hover:border-line-strong hover:text-fg"
          >
            <Download size={11} />
            CSV
          </button>
        ) : null}
      </div>

      <div className="min-h-0 flex-1">
        {run.status === "error" ? (
          <div className="m-3 flex items-start gap-2.5 border border-danger-fg bg-danger-bg px-3.5 py-3 text-danger-fg">
            <CircleAlert size={16} className="mt-px shrink-0" />
            <pre className="m-0 font-mono text-[12px] leading-relaxed whitespace-pre-wrap">{run.error}</pre>
          </div>
        ) : showTable ? (
          <TableView result={result} />
        ) : (
          <div className="flex h-full items-center justify-center bg-panel-alt">
            <div className="max-w-sm px-5 py-4 text-center">
              <PanelIcon size={36} strokeWidth={1.25} className="mx-auto mb-4 text-link" aria-hidden />
              <p role="status" className="m-0 font-mono text-[15px] text-fg">
                {panelMessages[run.status]}
              </p>
              {run.status === "idle" && (
                <p className="m-0 mt-2 text-[12px] leading-relaxed text-fg-muted">
                  <kbd className="border border-line bg-sub px-1.5 py-0.5 font-mono">⌘↵</kbd> runs the
                  statement at the cursor
                </p>
              )}
            </div>
          </div>
        )}
      </div>
    </section>
  );
}

function Status() {
  const run = useApp((state) => state.run);

  if (run.status === "running") {
    return (
      <span className="flex items-center gap-1.5 font-mono text-[11px] text-fg-muted">
        <LoaderCircle size={12} className="animate-spin text-fg-muted" />
        {run.streamedRows > 0 ? `${run.streamedRows.toLocaleString()} rows…` : "running…"}
      </span>
    );
  }
  if (run.status !== "done" || !run.result) {
    return null;
  }

  const { columns, rowCount, elapsedMs, truncated } = run.result;
  return (
    <span className="flex items-center gap-2.5 font-mono text-[11px] text-fg-muted">
      <span className="flex items-center gap-2">
        {columns.length > 0 && (
          <>
            <span aria-hidden className="h-2 w-2 bg-accent" />
            <span>{rowCount.toLocaleString()} rows ·</span>
          </>
        )}
        {Math.round(elapsedMs)} ms
      </span>
      {truncated ? (
        <span className="bg-warning-bg px-2 py-0.5 text-warning-fg">
          truncated at {ROW_LIMIT.toLocaleString()}
        </span>
      ) : null}
    </span>
  );
}
