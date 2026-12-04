/**
 * Download of the results on screen (the "Matched elements" cards): as JSON or as CSV.
 * A card holds `element` (a document, an aggregation table, any JSON value), `name` and `collection` (a label).
 *  - JSON: one card, its element; more cards, the list of their elements (each object with _collection when the card
 *    has a collection).
 *  - CSV: one row per document - or per row of a table (an array of objects: statistics, distinct values, CSV / JSON
 *    rows...) - with its fields flattened (dotted paths: dimensions.geo); arrays of values joined with "; ", other
 *    arrays as JSON text. The columns are the union of the fields, in the order they come; with more cards, a
 *    _collection column when they have one. UTF-8 with a BOM (Excel), comma-separated, RFC 4180 quoting.
 */
export interface ResultCard {
  name?: string;
  collection?: string;
  element: any;
}

const isObject = (value: any): boolean => value !== null && typeof value === 'object' && !Array.isArray(value);

/** The value of a CSV cell. */
function cell(value: any): string {
  if (value === null || value === undefined) return '';
  if (Array.isArray(value))
    return value.every(item => item === null || typeof item !== 'object') ? value.map(item => item ?? '').join('; ') : JSON.stringify(value);
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

/** An object flattened: { a: { b: 1 } } -> { "a.b": 1 } (arrays stay values). */
export function flatten(value: any, prefix = '', into: Record<string, any> = {}): Record<string, any> {
  if (!isObject(value)) {
    into[prefix || 'value'] = value;
    return into;
  }
  const keys = Object.keys(value);
  if (!keys.length && prefix) into[prefix] = '';
  for (const key of keys) {
    const path = prefix ? `${prefix}.${key}` : key;
    if (isObject(value[key])) flatten(value[key], path, into);
    else into[path] = value[key];
  }
  return into;
}

/** The rows of an element: the objects of a list of objects, else the element itself as one row. */
export function rowsOf(element: any): Record<string, any>[] {
  if (Array.isArray(element) && element.length && element.every(isObject)) return element.map(row => flatten(row));
  if (Array.isArray(element)) return element.map(value => ({ value }));
  return [flatten(element)];
}

const quote = (text: string): string => /[",\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;

export function toCsv(cards: ResultCard[]): string {
  const many = cards.length > 1;
  const rows = cards.flatMap(card => rowsOf(card.element).map(row =>
    many && card.collection ? { _collection: card.collection, ...row } : row));
  const columns: string[] = [];
  const seen = new Set<string>();
  for (const row of rows)
    for (const key of Object.keys(row))
      if (!seen.has(key)) {
        seen.add(key);
        columns.push(key);
      }
  const lines = [columns.map(quote).join(','), ...rows.map(row => columns.map(column => quote(cell(row[column]))).join(','))];
  return '﻿' + lines.join('\r\n') + '\r\n';
}

export function toJson(cards: ResultCard[]): string {
  const value = cards.length === 1
    ? cards[0].element
    : cards.map(card => card.collection && isObject(card.element) ? { _collection: card.collection, ...card.element } : card.element);
  return JSON.stringify(value, null, 2);
}

/** query-results-20261204-153012.<extension> (local time). */
export function exportFileName(extension: string, now = new Date()): string {
  const two = (n: number) => String(n).padStart(2, '0');
  const stamp = `${now.getFullYear()}${two(now.getMonth() + 1)}${two(now.getDate())}-${two(now.getHours())}${two(now.getMinutes())}${two(now.getSeconds())}`;
  return `query-results-${stamp}.${extension}`;
}

/** Saves the text as a file of the browser's downloads. */
export function download(fileName: string, text: string, type: string): void {
  const url = URL.createObjectURL(new Blob([text], { type }));
  const link = document.createElement('a');
  link.href = url;
  link.download = fileName;
  document.body.appendChild(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
