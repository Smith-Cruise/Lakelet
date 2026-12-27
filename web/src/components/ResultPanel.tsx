import { useCallback, useState } from "react";
import { CircleAlert, CircleCheck, Download, LoaderCircle, Waves } from "lucide-react";
import { Group, Panel } from "react-resizable-panels";
import { Button } from "./ui/button";
import { Alert, AlertDescription } from "./ui/alert";
import { Kbd, KbdGroup } from "./ui/kbd";
import { isApplePlatform } from "../editor/runMarks";
import { CellInspector, type InspectedCell } from "./CellInspector";
import { Gutter } from "./Gutter";
import { TableView } from "./TableView";
import { downloadCsv } from "../lib/csv";
import type { ResultSet } from "../lib/result";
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

  const [inspection, setInspection] = useState<{ result: ResultSet; cell: InspectedCell } | null>(null);
  const inspectedCell = result && inspection?.result === result ? inspection.cell : null;

  const onInspectCell = useCallback(
    (cell: InspectedCell | null) => {
      if (!result || cell === null) {
        setInspection(null);
      } else {
        setInspection({ result, cell });
      }
    },
    [result],
  );

  return (
    <section className="flex h-full min-h-0 flex-col">
      <div className="flex min-h-14 shrink-0 items-center gap-3 border-b border-divider bg-muted px-4 py-2">
        <h2 className="m-0 font-head text-base tracking-tight">
          Results
        </h2>
        <div className="flex-1" />
        <Status />
        {showTable ? (
          <Button
            variant="outline"
            size="sm"
            onClick={() => downloadCsv(result)}
          >
            <Download size={11} />
            CSV
          </Button>
        ) : null}
      </div>

      <div className="min-h-0 flex-1">
        {run.status === "error" ? (
          <div className="h-full overflow-auto p-4">
            <Alert variant="destructive">
              <CircleAlert />
              <AlertDescription className="min-w-0">
                <pre className="max-w-full font-mono text-sm break-words whitespace-pre-wrap">{run.error}</pre>
              </AlertDescription>
            </Alert>
          </div>
        ) : showTable ? (
          <Group orientation="horizontal" className="h-full">
            <Panel id="results-grid" minSize="35">
              <TableView
                result={result}
                inspectedCell={inspectedCell}
                onInspectCell={onInspectCell}
              />
            </Panel>
            {inspectedCell ? <Gutter direction="horizontal" /> : null}
            {inspectedCell ? (
              <Panel id="cell-inspector" defaultSize="38" minSize="22" maxSize="65">
                <CellInspector cell={inspectedCell} onClose={() => setInspection(null)} />
              </Panel>
            ) : null}
          </Group>
        ) : (
          <div className="flex h-full items-center justify-center bg-card">
            <div className="max-w-sm px-5 py-4 text-center">
              <PanelIcon size={36} strokeWidth={1.25} className="mx-auto mb-4 text-foreground" aria-hidden />
              <p role="status" className="m-0 font-mono text-[15px] text-foreground">
                {panelMessages[run.status]}
              </p>
              {run.status === "idle" && (
                <p className="m-0 mt-2 flex flex-wrap items-center justify-center gap-2 text-[12px] leading-relaxed text-muted-foreground">
                  <KbdGroup>
                    <Kbd>
                      {isApplePlatform ? (
                        <>
                          <span aria-hidden>⌘</span>
                          <span className="sr-only">Command</span>
                        </>
                      ) : "Ctrl"}
                    </Kbd>
                    <Kbd>Enter</Kbd>
                  </KbdGroup>
                  <span>runs the statement at the cursor</span>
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
      <span className="flex items-center gap-1.5 font-mono text-[11px] text-muted-foreground">
        <LoaderCircle size={12} className="animate-spin text-muted-foreground" />
        {run.streamedRows > 0 ? `${run.streamedRows.toLocaleString()} rows…` : "running…"}
      </span>
    );
  }
  if (run.status !== "done" || !run.result) {
    return null;
  }

  const { columns, rowCount, elapsedMs, truncated } = run.result;
  return (
    <span className="flex items-center gap-2.5 font-mono text-[11px] text-muted-foreground">
      <span className="flex items-center gap-2">
        {columns.length > 0 && (
          <>
            <span aria-hidden className="h-2 w-2 border border-border bg-success" />
            <span>{rowCount.toLocaleString()} rows ·</span>
          </>
        )}
        {Math.round(elapsedMs)} ms
      </span>
      {truncated ? (
        <span className="bg-primary px-2 py-0.5 text-primary-foreground">
          truncated at {ROW_LIMIT.toLocaleString()}
        </span>
      ) : null}
    </span>
  );
}
