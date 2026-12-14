/** Badge names the state of a run, thread or job, in that state's colour. */
export const Badge = ({ state }: { state: string }) => <span className={`badge ${state}`}>{state}</span>;
