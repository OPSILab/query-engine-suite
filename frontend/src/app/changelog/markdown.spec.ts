import { describe, expect, it } from 'vitest';
import { inline, renderMarkdown } from './markdown';

describe('the Markdown of the changelog', () => {
  it('headings one level down, lists (nested), paragraphs joined', () => {
    expect(renderMarkdown('# Week 51\n\nThe commit\nof Monday.\n\n## Backend\n\n- one\n- two\n  - two a\n- three'))
      .toBe('<h2>Week 51</h2><p>The commit of Monday.</p><h3>Backend</h3><ul><li>one</li><li>two<ul><li>two a</li></ul></li><li>three</li></ul>');
  });

  it('code, bold, italic, links (http, relative, #); no HTML of the file', () => {
    expect(inline('`a <b>` **bold** *(not committed)* [docs](https://x.org/a?b=1&c=2) [js](javascript:alert(1)) <img src=x>'))
      .toBe('<code>a &lt;b&gt;</code> <strong>bold</strong> <em>(not committed)</em> <a href="https://x.org/a?b=1&amp;c=2" target="_blank" rel="noopener">docs</a> [js](javascript:alert(1)) &lt;img src=x&gt;');
    expect(inline('a * b * c and snake_case_name')).toBe('a * b * c and snake_case_name');
  });

  it('a separator, Windows line ends', () => {
    expect(renderMarkdown('a\r\n\r\n---\r\n\r\nb')).toBe('<p>a</p><hr><p>b</p>');
  });
});
