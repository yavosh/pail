import { readFile, readdir, writeFile } from "node:fs/promises";
import { build } from "esbuild";

const result = await build({
  absWorkingDir: import.meta.dirname,
  entryPoints: ["src/app.jsx"],
  outfile: "../assets/app.js",
  bundle: true,
  minify: true,
  target: "es2022",
  jsxFactory: "h",
  jsxFragment: "Fragment",
  legalComments: "eof",
  metafile: true,
});

const packages = new Set();
for (const input of Object.keys(result.metafile.inputs)) {
  const match = input.match(/^(.*node_modules\/(?:@[^/]+\/)?[^/]+)\//);
  if (match) packages.add(match[1]);
}

const notices = new Map();
for (const folder of [...packages].sort()) {
  const directory = new URL(folder + "/", import.meta.url);
  const manifest = JSON.parse(await readFile(new URL("package.json", directory), "utf8"));
  const files = (await readdir(directory)).filter((name) => /^(license|licence|notice|copyright)/i.test(name)).sort();
  if (!files.length) throw new Error("Missing license notice for " + manifest.name);
  for (const file of files) {
    const text = (await readFile(new URL(file, directory), "utf8")).replace(/\r\n/g, "\n").trim();
    const titles = notices.get(text) || [];
    titles.push(`${manifest.name} ${manifest.version} (${file})`);
    notices.set(text, titles);
  }
}

const combined = [...notices].map(([text, titles]) => titles.join("\n") + "\n\n" + text).join("\n\n---\n\n");
await writeFile(new URL("../assets/licenses.txt", import.meta.url), combined + "\n");
