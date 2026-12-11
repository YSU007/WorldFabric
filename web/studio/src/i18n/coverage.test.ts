import { readdirSync, readFileSync } from 'node:fs'
import { expect, it } from 'vitest'
import ts from 'typescript'
import { messages } from './index'

const sourceRoot = new URL('../', import.meta.url)
const publicAttributes = new Set(['alt', 'aria-label', 'aria-description', 'placeholder', 'title'])
const technicalText = new Set(['API', 'English', 'HTTP', 'KiB', 'LOD', 'Studio', 'WorldFabric', 'XY', 'make studio', 'ms', '简体中文'])
const coordinatePlaceholder = 'placeholder="minX,minY,maxX,maxY"'
const surfaces = [...readdirSync(sourceRoot).filter((name) => name.endsWith('.tsx')), 'i18n/StudioError.tsx']

function studioAST(filename: string) {
  const content = readFileSync(new URL(filename, sourceRoot), 'utf8')
  return ts.createSourceFile(filename, content, ts.ScriptTarget.Latest, true, filename.endsWith('tsx') ? ts.ScriptKind.TSX : ts.ScriptKind.TS)
}

it('uses language resources for authored text throughout Studio', () => {
  const violations: string[] = []
  for (const filename of surfaces) {
    const ast = studioAST(filename)
    function visit(node: ts.Node) {
      if (ts.isJsxText(node)) {
        const text = node.getText(ast).trim()
        if (/\p{L}{2}/u.test(text) && !technicalText.has(text.replace(/^·\s*/, ''))) violations.push(`${filename}: ${text}`)
      }
      if (ts.isJsxAttribute(node) && publicAttributes.has(node.name.getText(ast)) && node.initializer && ts.isStringLiteral(node.initializer) && node.getText(ast) !== coordinatePlaceholder) {
        violations.push(`${filename}: ${node.getText(ast)}`)
      }
      ts.forEachChild(node, visit)
    }
    visit(ast)
  }
  expect(violations).toEqual([])
})

it('uses all shipped message keys or resolves them through a typed protocol lookup', () => {
  const dynamic = [
    /^world\.state\./, /^launch\.(quick|small|large)$/,
    /^scenario\.[a-z]+-/, /^map\.(small-arena|multi-cell-town|open-world|large-continent|massive-sparse-world)$/,
    /^layers\.(structure|population|runtime|observation|diagnostics|cells|chunks|entities|workers|authority|aoi|ghosts|routes|timers|density|labels|tileBoundaries)$/,
    /^tests\.(status|step)\./, /^observation\.(complete|partial)$/,
    /^playerObserver\.(radius|hysteresis|maxEntities)(Short)?$/, /^home\.(players|workers)\.other$/,
  ]
  const files = readdirSync(sourceRoot).filter((name) => /\.tsx?$/.test(name) && !name.endsWith('.test.ts'))
  const referenced = new Set<string>()
  function visit(node: ts.Node) {
    if (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) referenced.add(node.text)
    ts.forEachChild(node, visit)
  }
  for (const name of [...files, 'i18n/index.ts', 'i18n/recordingDetails.ts', 'i18n/StudioError.tsx']) visit(studioAST(name))
  const unused = Object.keys(messages).filter((key) => !referenced.has(key) && !dynamic.some((pattern) => pattern.test(key)))
  expect(unused).toEqual([])
})

it('defines each paired key once across the workspace resources', () => {
  const defined = new Set<string>()
  const duplicates: string[] = []
  function visit(node: ts.Node) {
    if (ts.isPropertyAssignment(node) && ts.isStringLiteral(node.name) &&
        ts.isArrayLiteralExpression(node.initializer) && node.initializer.elements.length === 2) {
      if (defined.has(node.name.text)) duplicates.push(node.name.text)
      defined.add(node.name.text)
    }
    ts.forEachChild(node, visit)
  }
  for (const file of readdirSync(new URL('i18n/', sourceRoot)).filter((name) => name.endsWith('.ts') && !name.endsWith('.test.ts'))) {
    visit(studioAST('i18n/' + file))
  }
  expect(duplicates).toEqual([])
  expect([...defined].sort()).toEqual(Object.keys(messages).sort())
})
