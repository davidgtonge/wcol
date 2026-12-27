# On your own web page

WCOL runs in a browser tab, so a page of yours can query a Parquet file without a server. To try that first, open the [playground](https://wcol.dev/playground/).

There is no package to install yet. You build the files once, from a clone, with the tools that [build and test](../CONTRIBUTING.md#build-and-test) lists:

```sh
git clone https://github.com/davidgtonge/wcol.git
cd wcol
npm ci
(cd rust && rustup target add wasm32-unknown-unknown && cargo fetch)
npm run build:coordinator-wasm
npm run build:browser
```

From `dist/browser`, copy these three to one folder of your site: `wcol.js`, `worker.js` and `wcol_coordinator.wasm`. A page next to that folder can then ask for a file and query it:

```html
<!DOCTYPE html>
<input type="file" accept=".parquet">
<pre></pre>
<script type="module">
  import { createWcol } from "./wcol/wcol.js";

  const wcol = createWcol();
  document.querySelector("input").addEventListener("change", async (event) => {
    const [file] = event.target.files;
    const answer = await wcol.query("SELECT COUNT(*) AS n FROM trips", file, { table: "trips" });
    document.querySelector("pre").textContent = JSON.stringify(answer.rows);
  });
</script>
```

The file is not uploaded. WCOL reads it from the disk, in background workers, so the page stays responsive.

## The call

`wcol.query(sql, source, options)` returns a promise of `{ columns, rows, truncated, stats }`. It fails with an `Error` whose message says what is wrong. The `source` is a `File`, a `Blob` or a URL.

| Option | Without it | Meaning |
|---|---|---|
| `table` | `"hits"` | What the query calls the file |
| `memoryBytes` | 1 GiB | The memory the query may use, from 64 MiB to 4 GiB |
| `threads` | up to 4 | The workers to share the query between, from 1 to 8. Without it, WCOL uses at most one for each core and each 256 MiB of memory. Fewer threads hold less memory |
| `rowCap` | 10,000 | The most rows to return. If there were more, `truncated` is true |
| `confirmDownload` | does not ask | A function that gets the number of bytes a query may read from its URL, and returns whether to go on |

`wcol.terminate()` stops the worker, and any query that is running.

## Files at a URL

WCOL reads only the parts of the file that the query needs. For that, the server has to answer range requests. If it is on another domain than your page, it also has to allow your page to read from it (CORS), and expose the headers `Content-Range`, `Accept-Ranges` and `ETag`.

If the file is replaced while a query reads it, the query fails with an error that says so. Run it again, and it reads the new file. WCOL can only notice this from what your server sends with each part of the file:

- With an `ETag`, WCOL notices any replacement. It has to be a strong one: an `ETag` that starts with `W/` is not used.
- Without one, WCOL compares `Last-Modified`, which your page can read without the server exposing it. That says only the second, so a replacement within the same second as the file before it can go unnoticed.
- With neither, WCOL compares the file's size, if the server exposes `Content-Range`. If it does not, WCOL notices only when the server says that a part it asks for is past the end of the file, or sends too few bytes.

When a replacement goes unnoticed, the answer can mix rows of the two files.

If several machines serve the file, they have to give it the same `ETag`, or without one the same `Last-Modified`. If they do not, WCOL cannot tell that from a replaced file, and the query fails.

## What is different in the browser

- A query whose groups do not fit in memory, or the rows of its join or window function, writes them to the browser's private storage for your site, and deletes them when it ends. Your page must be served over HTTPS (or from `localhost`), and the browser limits how much it may store. If the page has no such storage, or it is full, the query stops with an error.
- A query can still need more than its memory, for example with `ORDER BY` and a very large `LIMIT` or `OFFSET`. It then stops with an error too.
- It runs on at most four threads unless you ask for more, and on one where the browser cannot pass streams between workers.
- Some SQL runs only on your machine or on Cloudflare. [What is supported](https://wcol.dev/docs/#features) shows which.
