/**
 * Regenerate the Log Analytics table reference from Microsoft's published data.
 *
 *   npm run generate:tables
 *
 * The MicrosoftDocs/azure-monitor-docs repository is no longer public, so this
 * reads the two things Microsoft still serves directly.
 *
 *   learn.microsoft.com tables-features
 *       every table plus its Basic / Auxiliary / DCR / API support, and the
 *       authoritative spelling of each name. The page links to the metadata API
 *       below as the machine-readable list of tables.
 *   api.loganalytics.io/v1/metadata
 *       the anonymous Log Analytics metadata API: every table with its columns
 *       and types, in a single request.
 *
 * Writes two files. The index covers every table so we can tell "no such table"
 * apart from "that table can't be transformed". Columns are only collected for
 * transformation-capable tables, since nothing else can be a destination.
 *
 *   src/data/tables-index.json    name and feature flags
 *   src/data/tables-columns.json  column names and types
 */
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const outDir = resolve(root, "src/data");

const FEATURES_URL = "https://learn.microsoft.com/en-us/azure/azure-monitor/reference/tables-features";
const METADATA_URL = "https://api.loganalytics.io/v1/metadata";

const DCR_ICON = "collection-icon.svg";
const BASIC_ICON = "basic-table.svg";
const AUX_ICON = "auxiliary-table.svg";
const RETRIES = 5;

// Guards so a broken upstream fails the run instead of committing a gutted snapshot.
const MIN_TABLES = 500;
const MAX_MISSING_RATIO = 0.05;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Fetch a URL, retrying transient failures (network errors, 429, 5xx). Other statuses fail immediately. */
async function getText(url) {
  let lastError;
  for (let attempt = 0; attempt <= RETRIES; attempt++) {
    if (attempt) await sleep(2000 * 2 ** (attempt - 1));
    try {
      const res = await fetch(url, { headers: { "User-Agent": "dcr-kql-validator table refresh" } });
      if (res.ok) return await res.text();
      lastError = new Error(`${res.status} ${url}`);
      if (res.status !== 429 && res.status < 500) break;
    } catch (err) {
      lastError = new Error(`${err.message} ${url}`, { cause: err });
    }
  }
  throw lastError;
}

const ENTITIES = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'", nbsp: " " };

function decode(html) {
  return html
    .replace(/<[^>]*>/g, "")
    .replace(/&(?:#(\d+)|#x([0-9a-f]+)|(\w+));/gi, (m, dec, hex, name) =>
      dec ? String.fromCodePoint(+dec) : hex ? String.fromCodePoint(parseInt(hex, 16)) : (ENTITIES[name.toLowerCase()] ?? m),
    )
    .trim();
}

/**
 * Parse the feature matrix. Rows are `<tr>` with the linked table name first,
 * then the basic / aux / DCR / API cells. Support is signalled by an icon image
 * (or a tick for the API); unsupported cells are empty.
 */
function parseFeatureMatrix(html) {
  const tables = [];
  for (const [, row] of html.matchAll(/<tr[^>]*>([\s\S]*?)<\/tr>/g)) {
    const [first = "", basic = "", aux = "", dcr = "", api = ""] = [...row.matchAll(/<td[^>]*>([\s\S]*?)<\/td>/g)].map((m) => m[1]);

    const link = first.match(/<a\s[^>]*href="tables\/[^"]+"[^>]*>([\s\S]*?)<\/a>/);
    if (!link) continue;

    tables.push({
      name: decode(link[1]),
      basic: basic.includes(BASIC_ICON),
      aux: aux.includes(AUX_ICON),
      transform: dcr.includes(DCR_ICON),
      api: decode(api).length > 0 || /<img\s/.test(api),
    });
  }
  return tables;
}

/** Order columns the way the docs did: alphabetical, with the leading underscore of system columns ignored. */
const sortKey = (name) => name.replace(/^_/, "").toLowerCase();

/** Map of lowercase table name -> [[column, type], ...] from the metadata API. */
function parseMetadata(json) {
  const columns = new Map();
  for (const table of JSON.parse(json).tables ?? []) {
    const list = (table.columns ?? [])
      .filter((c) => c.name && c.type)
      .map((c) => [c.name, String(c.type).toLowerCase()])
      .sort((a, b) => sortKey(a[0]).localeCompare(sortKey(b[0])));
    columns.set(String(table.name).toLowerCase(), list);
  }
  return columns;
}

const all = parseFeatureMatrix(await getText(FEATURES_URL));
if (all.length < MIN_TABLES) {
  throw new Error(`Feature matrix parsed to ${all.length} tables (expected at least ${MIN_TABLES}); the upstream format probably changed`);
}

const metadata = parseMetadata(await getText(METADATA_URL));
if (metadata.size < MIN_TABLES) {
  throw new Error(`Metadata API returned ${metadata.size} tables (expected at least ${MIN_TABLES}); the upstream format probably changed`);
}

const transformable = all.filter((t) => t.transform);
console.log(`Tables in the feature matrix: ${all.length}`);
console.log(`Support DCR transformations:  ${transformable.length}`);

const withColumns = transformable.map((table) => ({ ...table, columns: metadata.get(table.name.toLowerCase()) ?? [] }));
const missing = withColumns.filter((t) => !t.columns.length);
for (const t of missing) console.warn(`  No columns found for ${t.name}`);

if (missing.length > transformable.length * MAX_MISSING_RATIO) {
  throw new Error(`${missing.length} of ${transformable.length} tables have no columns; refusing to overwrite the snapshot`);
}

all.sort((a, b) => a.name.localeCompare(b.name));

const index = {
  generated: new Date().toISOString().slice(0, 10),
  source: FEATURES_URL,
  // [name, transform, api, basic, aux] with flags as 0/1
  tables: all.map((t) => [t.name, t.transform ? 1 : 0, t.api ? 1 : 0, t.basic ? 1 : 0, t.aux ? 1 : 0]),
};

const columns = {
  generated: index.generated,
  source: METADATA_URL,
  // name -> [[column, type], ...]
  tables: Object.fromEntries(withColumns.filter((t) => t.columns.length).map((t) => [t.name, t.columns])),
};

await mkdir(outDir, { recursive: true });
await writeFile(resolve(outDir, "tables-index.json"), JSON.stringify(index));
await writeFile(resolve(outDir, "tables-columns.json"), JSON.stringify(columns));

const kb = (value) => (Buffer.byteLength(JSON.stringify(value)) / 1024).toFixed(1);
const columnCount = Object.values(columns.tables).reduce((n, c) => n + c.length, 0);

console.log(`\nTables without columns:       ${missing.length}`);
console.log(`Tables with columns:          ${Object.keys(columns.tables).length}`);
console.log(`Columns captured:             ${columnCount}`);
console.log(`tables-index.json             ${kb(index)} KB`);
console.log(`tables-columns.json           ${kb(columns)} KB`);
