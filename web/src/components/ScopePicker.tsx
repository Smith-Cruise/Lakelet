import { useEffect } from "react";
import { useQuery } from "@tanstack/react-query";
import { Button } from "./ui/button";
import {
  DropdownMenu, DropdownMenuContent, DropdownMenuRadioGroup,
  DropdownMenuRadioItem, DropdownMenuTrigger,
} from "./ui/dropdown-menu";
import { ChevronDown, Database, Folder, type LucideIcon } from "lucide-react";
import { listCatalogs, listSchemas } from "../flight/client";
import { useApp, type EditorTab } from "../store";

/**
 * The catalog and schema this tab's statements resolve against, as two
 * dropdown chips. They read the same query keys as the explorer, so a list
 * fetched for one is ready for the other.
 */
export function ScopePicker({ tab }: { tab: EditorTab }) {
  const setTabScope = useApp((state) => state.setTabScope);
  const catalogs = useQuery({ queryKey: ["catalogs"], queryFn: listCatalogs });
  const schemas = useQuery({
    queryKey: ["schemas", tab.catalog],
    queryFn: () => listSchemas(tab.catalog),
  });

  // A tab with no schema would resolve names against the server default,
  // which most catalogs do not have; take the catalog's first schema instead.
  useEffect(() => {
    if (tab.schema === undefined && schemas.data && schemas.data.length > 0) {
      setTabScope(tab.id, tab.catalog, schemas.data[0]);
    }
  }, [tab.id, tab.catalog, tab.schema, schemas.data, setTabScope]);

  return (
    <div className="flex min-w-0 items-center gap-3">
      <Chip
        name="Catalog"
        icon={Database}
        label={tab.catalog}
        options={catalogs.data ?? []}
        // A new catalog has its own schemas; the effect above fills in the
        // first one as soon as the list arrives.
        onSelect={(catalog) => setTabScope(tab.id, catalog, undefined)}
      />
      <Chip
        name="Schema"
        icon={Folder}
        label={tab.schema ?? "select schema"}
        muted={!tab.schema}
        options={schemas.data ?? []}
        onSelect={(schema) => setTabScope(tab.id, tab.catalog, schema)}
      />
    </div>
  );
}

interface ChipProps {
  name: string;
  icon: LucideIcon;
  label: string;
  muted?: boolean;
  options: string[];
  onSelect: (value: string) => void;
}

function Chip({ name, icon: Icon, label, muted, options, onSelect }: ChipProps) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="outline" className="min-w-0 max-w-52 font-mono text-sm" aria-label={`${name}: ${label}`} title={label}>
          <Icon />
          <span className={muted ? "truncate text-muted-foreground" : "truncate"}>{label}</span>
          <ChevronDown />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="start" sideOffset={8} className="max-h-80 max-w-sm min-w-48 font-mono">
        {options.length === 0 ? (
          <div className="px-2 py-1.5 text-sm text-muted-foreground">nothing to choose</div>
        ) : (
          <DropdownMenuRadioGroup value={label} onValueChange={onSelect}>
            {options.map((option) => (
              <DropdownMenuRadioItem key={option} value={option} className="break-all data-[state=checked]:bg-primary data-[state=checked]:text-primary-foreground">
                {option}
              </DropdownMenuRadioItem>
            ))}
          </DropdownMenuRadioGroup>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
