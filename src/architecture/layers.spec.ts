/**
 * Architecture guard: enforces the DDD dependency rules over the src/ tree.
 *
 * Plain fs/path walk — no Nest testing module and no database involved.
 * The spec lives in src/architecture and skips *.spec.ts files and this folder.
 */
import { readFileSync, readdirSync } from 'node:fs';
import { join, relative, resolve, sep } from 'node:path';

const SRC_DIR = resolve(__dirname, '..');
const SERVICE_ROOT = resolve(SRC_DIR, '..');
const ARCHITECTURE_DIR = join(SRC_DIR, 'architecture');

const LAYER_DIRS = ['application', 'domain', 'infrastructure', 'presentation'];
const LAYERS_DOMAIN_MUST_NOT_REACH = [
  'application',
  'infrastructure',
  'presentation',
];
const LAYERS_APPLICATION_MUST_NOT_REACH = ['infrastructure', 'presentation'];
const NEW_SCHEMA_NEEDLE = 'new Schema(';

/** Collect every non-spec source file under src/, skipping the architecture folder. */
function sourceFiles(directory: string): string[] {
  const found: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const fullPath = join(directory, entry.name);
    if (entry.isDirectory()) {
      if (fullPath === ARCHITECTURE_DIR) continue;
      found.push(...sourceFiles(fullPath));
    } else if (entry.isFile() && !fullPath.endsWith('.spec.ts')) {
      found.push(fullPath);
    }
  }
  return found;
}

/** Extract module specifiers: import/export ... from '...', bare import '...', require('...'). */
function moduleSpecifiers(content: string): string[] {
  const patterns = [
    /\bimport\s+(?:type\s+)?[^;'"]*?\bfrom\s*['"]([^'"]+)['"]/g,
    /\bimport\s+['"]([^'"]+)['"]/g,
    /\bexport\s+(?:type\s+)?[^;'"]*?\bfrom\s*['"]([^'"]+)['"]/g,
    /\brequire\s*\(\s*['"]([^'"]+)['"]\s*\)/g,
  ];
  const specifiers: string[] = [];
  for (const pattern of patterns) {
    let match: RegExpExecArray | null;
    while ((match = pattern.exec(content)) !== null) {
      specifiers.push(match[1]);
    }
  }
  return specifiers;
}

/** The layer folder a file sits in (first segment under src/), or null for shared code. */
function layerOf(file: string): string | null {
  const [segment] = relative(SRC_DIR, file).split(sep);
  return LAYER_DIRS.includes(segment) ? segment : null;
}

/** True when a forbidden domain package is imported (mongoose, @nestjs/*, @lib-infrastructure/database). */
function isForbiddenDomainPackage(specifier: string): boolean {
  if (specifier === 'mongoose' || specifier.startsWith('mongoose/'))
    return true;
  if (specifier.startsWith('@nestjs/')) return true;
  return (
    specifier === '@lib-infrastructure/database' ||
    specifier.startsWith('@lib-infrastructure/database/')
  );
}

/** True when a relative specifier resolves into the given layer folder. */
function resolvesIntoLayer(
  file: string,
  specifier: string,
  layer: string,
): boolean {
  if (!specifier.startsWith('.')) return false;
  const target = resolve(join(file, '..'), specifier);
  const relativeToLayer = relative(join(SRC_DIR, layer), target);
  return relativeToLayer === '' || !relativeToLayer.startsWith('..');
}

const files = sourceFiles(SRC_DIR);
const serviceRelative = (file: string) => relative(SERVICE_ROOT, file);

describe('architecture layer rules', () => {
  it('keeps src/domain free of framework and outer-layer imports', () => {
    const violations: string[] = [];
    for (const file of files) {
      if (layerOf(file) !== 'domain') continue;
      for (const specifier of moduleSpecifiers(readFileSync(file, 'utf8'))) {
        const forbidden =
          isForbiddenDomainPackage(specifier) ||
          LAYERS_DOMAIN_MUST_NOT_REACH.some((layer) =>
            resolvesIntoLayer(file, specifier, layer),
          );
        if (forbidden)
          violations.push(`${serviceRelative(file)} -> ${specifier}`);
      }
    }
    expect(violations).toEqual([]);
  });

  it('keeps src/application free of infrastructure and presentation imports', () => {
    const violations: string[] = [];
    for (const file of files) {
      if (layerOf(file) !== 'application') continue;
      for (const specifier of moduleSpecifiers(readFileSync(file, 'utf8'))) {
        if (
          LAYERS_APPLICATION_MUST_NOT_REACH.some((layer) =>
            resolvesIntoLayer(file, specifier, layer),
          )
        ) {
          violations.push(`${serviceRelative(file)} -> ${specifier}`);
        }
      }
    }
    expect(violations).toEqual([]);
  });

  it('has no module creating a mongoose schema directly', () => {
    const offenders = files
      .filter((file) => readFileSync(file, 'utf8').includes(NEW_SCHEMA_NEEDLE))
      .map(serviceRelative);
    expect(offenders).toEqual([]);
  });
});
