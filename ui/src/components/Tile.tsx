import type { ReactNode } from "react";

interface TileProps {
  label: string;
  value: ReactNode;
  note?: ReactNode;
  tone?: "warn" | "bad" | false;
}

/** Tile is one headline figure. */
export function Tile({ label, value, note, tone }: TileProps) {
  return (
    <div className={`tile ${tone || ""}`}>
      <div className="tile-label">{label}</div>
      <div className="tile-value">{value}</div>
      {note && <div className="tile-note">{note}</div>}
    </div>
  );
}
