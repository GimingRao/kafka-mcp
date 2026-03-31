export function formatRows(rows: Array<Record<string, string | number | null>>): string {
  if (rows.length === 0) {
    return "No results.";
  }

  const headers = Object.keys(rows[0]);
  const widths = headers.map((header) =>
    Math.max(
      header.length,
      ...rows.map((row) => String(row[header] ?? "").length),
    ),
  );

  const formatLine = (values: string[]) =>
    values.map((value, index) => value.padEnd(widths[index])).join("  ");

  const lines = [
    formatLine(headers),
    formatLine(widths.map((width) => "-".repeat(width))),
  ];

  for (const row of rows) {
    lines.push(formatLine(headers.map((header) => String(row[header] ?? ""))));
  }

  return lines.join("\n");
}
