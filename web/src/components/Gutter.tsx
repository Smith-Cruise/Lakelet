import { Separator } from "react-resizable-panels";

/** A hairline between panels with an 8px grab area; it goes full ink while hovered or dragged. */
export function Gutter({ direction }: { direction: "horizontal" | "vertical" }) {
  const horizontal = direction === "horizontal";
  return (
    <Separator
      className={`group relative outline-none ${horizontal ? "w-px" : "h-px"} bg-divider data-[separator=active]:bg-ring data-[separator=hover]:bg-ring`}
    >
      <div className={`absolute ${horizontal ? "inset-y-0 -left-1 w-2" : "inset-x-0 -top-1 h-2"}`} />
    </Separator>
  );
}
