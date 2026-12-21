// SPDX-FileCopyrightText: 2026 University of Strasbourg
// SPDX-FileContributor: Christophe Prud'homme
// SPDX-FileContributor: Cemosis
// SPDX-License-Identifier: Apache-2.0

import assert from 'node:assert/strict'
import { readFileSync, readdirSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { gunzipSync } from 'node:zlib'

const site = 'public'
const base = 'https://feelpp.github.io/kub-cli/'
const read = file => readFileSync(join(site, file), 'utf8')
const urls = new Set([...read('sitemap.xml').matchAll(/<loc>([^<]+)<\/loc>/g)].map(match => match[1]))
const { languages: { en } } = JSON.parse(read('pagefind/pagefind-entry.json'))
assert.equal(en.page_count, urls.size, 'The English search index must cover the guide')
for (const asset of ['pagefind.js', 'pagefind-worker.js', `pagefind.${en.hash}.pf_meta`, `wasm.${en.wasm}.pagefind`]) {
  assert(statSync(join(site, 'pagefind', asset)).size, `Empty Pagefind asset: ${asset}`)
}

const fragments = join(site, 'pagefind/fragment')
let foundSection = false
for (const file of readdirSync(fragments).filter(name => name.endsWith('.pf_fragment'))) {
  const data = gunzipSync(readFileSync(join(fragments, file))).toString()
  const page = JSON.parse(data.slice('pagefind_dcd'.length))
  const path = page.url.replace(/^\//, '')
  assert(urls.delete(base + path), `Unexpected or duplicate result: ${page.url}`)
  const html = read(path)
  assert.match(html, /data-search="pagefind"/, path)
  assert.doesNotMatch(html, /href="(?:terms-of-use|[\w-]+-policy)\.html"/, path)
  if (path.endsWith('/tutorial/validation-and-troubleshooting.html')) {
    // This text only appears in the body. A menu-only search would miss it.
    assert(page.content.includes('postprocessing'))
    const id = '_3_common_issues'
    assert(page.anchors.some(anchor => anchor.id === id) && html.includes(`id="${id}"`))
    foundSection = true
  }
}
assert(foundSection, 'Missing troubleshooting section')
assert.deepEqual([...urls], [], 'Pages missing from Pagefind')
const home = read('index.html').match(/<link rel="canonical" href="([^"]+)"/)[1]
assert(home.startsWith(base))
assert(read('404.html').includes(`href="${new URL(home).pathname}">return to`), 'Broken 404 return link')
console.log(`Verified ${en.page_count} searchable pages under ${base}`)
