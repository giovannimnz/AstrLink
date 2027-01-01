import { isAbsolute, join } from "node:path";

// The caller supplies trusted profile roots. A client may only select an ID.
export function launchAcpProfile<T>(
  profiles: ReadonlyMap<string, string>,
  id: string,
  launch: (home: string, args: string[]) => T,
): T {
  const home = profiles.get(id);
  if (!home || !isAbsolute(home))
    throw new Error("Unknown or invalid ACP profile");
  return launch(home, [
    "acp",
    "--stdio",
    "--process-per-session",
    "--gemini-dir",
    join(home, "gemini"),
    "--app-data-dir",
    join(home, "app"),
  ]);
}
