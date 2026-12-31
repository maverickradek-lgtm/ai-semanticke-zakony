import type { CtxItem, NsMatch } from "./index.ts";

// Verejny (anon) klic databaze judikatury NS/NSS.
const NS_SUPABASE_URL = "https://ejjkyrprdzetxfwlkboa.supabase.co";
const NS_ANON_KEY =
  "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6ImVqamt5cnByZHpldHhmd2xrYm9hIiwicm9sZSI6ImFub24iLCJpYXQiOjE3ODQzOTczMDIsImV4cCI6MjA5OTk3MzMwMn0.7owC8Bdp6hSsiWZ8EvUnm2lHHxMAeJnxRLvvEzBjzlA";
const STORAGE_TIMEOUT_MS = 8_000;

export function geminiHeaders(key: string): Record<string, string> {
  return { "Content-Type": "application/json", "x-goog-api-key": key };
}

export function tavilyHeaders(key: string): Record<string, string> {
  return { "Content-Type": "application/json", "Authorization": `Bearer ${key}` };
}

export async function fetchWithTimeout(url: string, options: RequestInit, timeoutMs: number): Promise<Response> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

async function fetchStorageContent(supabaseUrl: string, serviceKey: string, chunkId: string): Promise<string | null> {
  try {
    const res = await fetchWithTimeout(
      `${supabaseUrl}/storage/v1/object/chunk-content/${chunkId}.txt`,
      { headers: { apikey: serviceKey, Authorization: `Bearer ${serviceKey}` } },
      STORAGE_TIMEOUT_MS
    );
    if (!res.ok) return null;
    return await res.text();
  } catch {
    return null;
  }
}

export async function hydrateContent(items: CtxItem[], supabaseUrl: string, serviceKey: string): Promise<void> {
  await Promise.all(
    items.map(async (m) => {
      if ((!m.content || m.content.length === 0) && m.id) {
        const fetched = await fetchStorageContent(supabaseUrl, serviceKey, m.id);
        if (fetched != null) m.content = fetched;
      }
    })
  );
}

export async function queryNsChunks(embedding: number[], matchCount: number): Promise<NsMatch[]> {
  try {
    const res = await fetch(`${NS_SUPABASE_URL}/rest/v1/rpc/match_chunks_ns`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        apikey: NS_ANON_KEY,
        Authorization: `Bearer ${NS_ANON_KEY}`,
      },
      body: JSON.stringify({ query_embedding: embedding, match_count: matchCount }),
    });
    if (!res.ok) return [];
    const rows = await res.json();
    if (!Array.isArray(rows)) return [];
    return rows.map((r: any) => ({
      doc_title: r.doc_title,
      doc_url: r.doc_url,
      doc_type: r.doc_type,
      heading: r.heading,
      content: r.content,
      similarity: r.similarity,
    }));
  } catch {
    return [];
  }
}

export async function queryJudikatChunks(embedding: number[], matchCount: number): Promise<NsMatch[]> {
  try {
    const res = await fetch(`${NS_SUPABASE_URL}/rest/v1/rpc/match_chunks_judikat`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        apikey: NS_ANON_KEY,
        Authorization: `Bearer ${NS_ANON_KEY}`,
      },
      body: JSON.stringify({ query_embedding: embedding, match_count: matchCount }),
    });
    if (!res.ok) return [];
    const rows = await res.json();
    if (!Array.isArray(rows)) return [];
    return rows.map((r: any) => ({
      doc_title: r.doc_title,
      doc_url: r.doc_url,
      doc_type: r.doc_type,
      heading: r.heading,
      content: r.content,
      similarity: r.similarity,
    }));
  } catch {
    return [];
  }
}
