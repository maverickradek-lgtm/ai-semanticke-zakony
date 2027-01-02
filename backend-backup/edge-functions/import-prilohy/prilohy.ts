export type Fragment = { eli?: string; xhtml?: string };
export type Priloha = { heading: string; content: string };

const PART_CHARS = 6000;

export function cleanHtml(t: string): string {
  return (t || "").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim();
}

// Prilohu pozname podle ELI: .../prilohy/priloha_2a[/...]
export function groupPrilohy(fragments: Fragment[]): Priloha[] {
  const groups = new Map<string, string[]>();
  for (const f of fragments) {
    const m = (f.eli ?? "").match(/\/prilohy\/priloha(?:_([0-9a-z]+))?(?:\/|$)/i);
    if (!m) continue;
    const heading = m[1] ? `Příloha č. ${m[1]}` : "Příloha";
    groups.set(heading, [...(groups.get(heading) ?? []), f.xhtml ?? ""]);
  }
  return Array.from(groups, ([heading, parts]) => ({ heading, content: cleanHtml(parts.join(" ")) }))
    .filter((p) => p.content);
}

// Nejvys 3 useky se stejnym nadpisem - vic jich ai-query (versions.ts) nesparuje.
export function splitContent(content: string): string[] {
  const size = Math.max(PART_CHARS, Math.ceil(content.length / 3) + 200);
  const parts: string[] = [];
  let rest = content;
  while (rest.length > size) {
    const cut = rest.lastIndexOf(" ", size);
    const at = cut > size - 200 ? cut : size;
    parts.push(rest.slice(0, at).trim());
    rest = rest.slice(at).trim();
  }
  if (rest) parts.push(rest);
  return parts;
}
