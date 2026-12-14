export interface EventView {
  seq: number;
  at: string;
  kind: string;
  detail?: string;
  value?: string;
  error?: string;
}

/** The events between two offsets of a thread's history. */
export interface EventPage {
  events: EventView[] | null;
  from: number;
  next: number;
  done: boolean;
}

/** fetchEvents reads a page forwards from an offset, or backwards from one. */
export async function fetchEvents(
  run: string,
  thread: string,
  where: { from: number } | { before: number },
  limit: number,
): Promise<EventPage> {
  const query = new URLSearchParams({ ...where, limit } as unknown as Record<string, string>);
  const r = await fetch(`api/runs/${encodeURIComponent(run)}/threads/${encodeURIComponent(thread)}?${query}`);
  if (!r.ok) throw new Error((await r.text()).trim() || r.statusText);
  return r.json();
}
