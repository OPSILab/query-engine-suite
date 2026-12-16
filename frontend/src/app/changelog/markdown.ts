/**
 * A small Markdown renderer for the changelog (assets/changelog): headings (# -> h2, the page has its h1), lists
 * ("- " / "* ", nested by indentation), paragraphs, `code`, **bold**, *italic*, [links](http...). Everything is
 * escaped first: no HTML of the file gets into the page.
 */
const escape = (text: string) => text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;').replace(/'/g, '&#39;');

export function inline(text: string): string {
  const codes: string[] = [];
  let html = escape(text).replace(/`([^`]+)`/g, (_, code) => `\u0000${codes.push(code) - 1}\u0000`);
  html = html
    .replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (all, label, url) =>
      /^(https?:\/\/|\/|#)/i.test(url.replace(/&amp;/g, '&')) ? `<a href="${url}" target="_blank" rel="noopener">${label}</a>` : all)
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/(^|[^*\w])\*([^*\s][^*]*?)\*(?![*\w])/g, '$1<em>$2</em>');
  return html.replace(/\u0000(\d+)\u0000/g, (_, i) => `<code>${codes[Number(i)]}</code>`);
}

export function renderMarkdown(markdown: string): string {
  const out: string[] = [];
  const lists: number[] = []; // the indentation of each open list
  let paragraph: string[] = [];
  const closeParagraph = () => {
    if (paragraph.length) out.push(`<p>${inline(paragraph.join(' '))}</p>`);
    paragraph = [];
  };
  const closeLists = (to = -1) => {
    while (lists.length && lists[lists.length - 1] > to) {
      lists.pop();
      out.push('</li></ul>');
    }
  };
  for (const raw of String(markdown || '').replace(/\r\n?/g, '\n').split('\n')) {
    const line = raw.replace(/\s+$/, '');
    const heading = /^(#{1,4})\s+(.*)$/.exec(line);
    const item = /^(\s*)[-*]\s+(.*)$/.exec(line);
    if (!line.trim() || /^-{3,}$/.test(line.trim())) {
      closeParagraph();
      if (!line.trim()) continue;
      closeLists();
      out.push('<hr>');
    }
    else if (heading) {
      closeParagraph();
      closeLists();
      const level = Math.min(heading[1].length + 1, 5);
      out.push(`<h${level}>${inline(heading[2])}</h${level}>`);
    }
    else if (item) {
      closeParagraph();
      const indent = item[1].length;
      if (!lists.length || indent > lists[lists.length - 1]) {
        out.push('<ul><li>');
        lists.push(indent);
      }
      else {
        closeLists(indent);
        out.push('</li><li>');
      }
      out.push(inline(item[2]));
    }
    else if (lists.length && /^\s+/.test(line)) {
      out.push(' ' + inline(line.trim())); // the continuation of a list item
    }
    else {
      closeLists();
      paragraph.push(line.trim());
    }
  }
  closeParagraph();
  closeLists();
  return out.join('');
}
