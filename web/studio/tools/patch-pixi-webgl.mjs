// Local fixes for PixiJS #12213 and #12308 while the lockfile uses 8.23.0.
import { readFile, writeFile } from 'node:fs/promises'

const directory = new URL('../node_modules/pixi.js/', import.meta.url)
const shaderName = '  name = name.replace(/\\s+/g, "-");\n'
const stableName = `  // These built-in programs are created for each WebGL context.
  // A stable debug name keeps identical GLSL from adding new global cache keys.
  if (name === "graphics" || name === "big-triangle") {
    if (src.includes("#define SHADER_NAME")) return src;
    const stage = isFragment ? "fragment" : "vertex";
    return "#define SHADER_NAME " + name + "-" + stage + "\\n" + src;
  }
`
const destroyBackBuffer = '  destroy() {\n    if (this._backBufferTexture) {'
const destroyShader = '  destroy() {\n    this._bigTriangleShader?.destroy();\n    this._bigTriangleShader = null;\n    if (this._backBufferTexture) {'
const patches = [
  {
    file: 'lib/rendering/renderers/gl/shader/program/preprocessors/setProgramName',
    before: shaderName,
    after: shaderName + stableName,
  },
  {
    file: 'lib/rendering/renderers/gl/GlBackBufferSystem',
    before: destroyBackBuffer,
    after: destroyShader,
  },
]

for (const { file, before, after } of patches) {
  for (const format of ['mjs', 'js']) {
    const path = new URL(`${file}.${format}`, directory)
    const source = await readFile(path, 'utf8')
    if (source.includes(after)) continue
    if (source.split(before).length !== 2) throw new Error(`Unexpected PixiJS source in ${file}.${format}`)
    await writeFile(path, source.replace(before, after))
  }
}
