import type { ReactNode } from "react";

export interface Column {
  title: string;
  /** Says what the figures in the column are, in small print. */
  note?: string;
  numeric?: boolean;
}

/** Table is a titled grid; empty is shown when it has no rows. */
export function Table({ columns, empty, children }: { columns: Column[]; empty?: string; children: ReactNode }) {
  return (
    <table className="grid">
      <thead>
        <tr>
          {columns.map((c) => (
            <th key={c.title} className={c.numeric ? "num" : undefined}>
              {c.title}
              {c.note && <div className="small">{c.note}</div>}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {children}
        {empty && (
          <tr>
            <td className="empty" colSpan={columns.length}>
              {empty}
            </td>
          </tr>
        )}
      </tbody>
    </table>
  );
}
