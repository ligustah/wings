import { useSyncExternalStore } from "react";
import type { View } from "./live/store";

/** The page shown, kept in the URL's hash so that it can be linked to. */
export interface Route {
  view: View;
  run?: string;
  thread?: string;
}

export function parseRoute(hash: string): Route {
  if (hash === "#streams") return { view: "streams" };
  const q = new URLSearchParams(hash.slice(1));
  const run = q.get("run");
  if (run) return { view: "run", run, thread: q.get("thread") ?? undefined };
  return hash === "#run" ? { view: "run" } : { view: "overview" };
}

export function routeHref({ view, run, thread }: Route): string {
  if (view === "run" && run) return "#" + new URLSearchParams(thread ? { run, thread } : { run });
  return view === "overview" ? "#" : "#" + view;
}

export function navigate(route: Route) {
  location.hash = routeHref(route);
}

// The parsed route is kept so that an unchanged hash is an unchanged object.
let hash = location.hash;
let route = parseRoute(hash);

function current(): Route {
  if (hash !== location.hash) {
    hash = location.hash;
    route = parseRoute(hash);
  }
  return route;
}

function subscribe(listener: () => void) {
  window.addEventListener("hashchange", listener);
  return () => window.removeEventListener("hashchange", listener);
}

export const useRoute = () => useSyncExternalStore(subscribe, current);
