'use strict';

// Minimal JSON Schema (draft-07 subset) validator. The palette uses one schema per contract
// (schedule, command, event) for the dialog, the runtime start and dynamic add (SCH-ARCH-4),
// without a runtime dependency on a full validator.

function typeOf(value) {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number';
  return typeof value;
}

function typeMatches(expected, value) {
  const actual = typeOf(value);
  const list = Array.isArray(expected) ? expected : [expected];
  return list.some((t) => t === actual || (t === 'number' && actual === 'integer'));
}

function validate(schema, value, root = schema, path = '') {
  const errors = [];
  check(schema, value, root, path, errors);
  return errors;
}

function resolveRef(ref, root) {
  if (!ref.startsWith('#/')) throw new TypeError(`Unsupported $ref ${ref}`);
  let node = root;
  for (const part of ref.slice(2).split('/')) node = node && node[part];
  if (!node) throw new TypeError(`Unresolved $ref ${ref}`);
  return node;
}

function check(schema, value, root, path, errors) {
  if (schema === true || schema === undefined) return;
  if (schema === false) { errors.push({ path, message: 'is not allowed' }); return; }
  if (schema.$ref) { check(resolveRef(schema.$ref, root), value, root, path, errors); return; }
  const at = path || 'value';
  if (schema.type !== undefined && !typeMatches(schema.type, value)) {
    errors.push({ path: at, message: `must be ${Array.isArray(schema.type) ? schema.type.join(' or ') : schema.type}` });
    return;
  }
  if (schema.const !== undefined && value !== schema.const) errors.push({ path: at, message: `must be ${JSON.stringify(schema.const)}` });
  if (schema.enum && !schema.enum.some((e) => e === value)) errors.push({ path: at, message: `must be one of ${schema.enum.join(', ')}` });
  if (typeof value === 'string') {
    const len = Array.from(value).length;
    if (schema.minLength !== undefined && len < schema.minLength) errors.push({ path: at, message: `must have at least ${schema.minLength} characters` });
    if (schema.maxLength !== undefined && len > schema.maxLength) errors.push({ path: at, message: `must have at most ${schema.maxLength} characters` });
    if (schema.pattern && !new RegExp(schema.pattern).test(value)) errors.push({ path: at, message: 'has an invalid format' });
  }
  if (typeof value === 'number') {
    if (schema.minimum !== undefined && value < schema.minimum) errors.push({ path: at, message: `must be >= ${schema.minimum}` });
    if (schema.maximum !== undefined && value > schema.maximum) errors.push({ path: at, message: `must be <= ${schema.maximum}` });
  }
  if (Array.isArray(value)) {
    if (schema.minItems !== undefined && value.length < schema.minItems) errors.push({ path: at, message: `must have at least ${schema.minItems} items` });
    if (schema.maxItems !== undefined && value.length > schema.maxItems) errors.push({ path: at, message: `must have at most ${schema.maxItems} items` });
    if (schema.items) value.forEach((item, i) => check(schema.items, item, root, `${path}[${i}]`, errors));
  }
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    for (const key of schema.required || []) {
      if (value[key] === undefined) errors.push({ path: path ? `${path}.${key}` : key, message: 'is required' });
    }
    const props = schema.properties || {};
    for (const [key, child] of Object.entries(value)) {
      const childPath = path ? `${path}.${key}` : key;
      if (Object.prototype.hasOwnProperty.call(props, key)) check(props[key], child, root, childPath, errors);
      else if (schema.additionalProperties === false) errors.push({ path: childPath, message: 'is not allowed' });
      else if (schema.additionalProperties && typeof schema.additionalProperties === 'object') check(schema.additionalProperties, child, root, childPath, errors);
    }
  }
  for (const sub of schema.allOf || []) check(sub, value, root, path, errors);
  if (schema.anyOf && !schema.anyOf.some((sub) => validate(sub, value, root, path).length === 0)) {
    errors.push({ path: at, message: 'does not match any allowed form' });
  }
  if (schema.oneOf) {
    const matches = schema.oneOf.filter((sub) => validate(sub, value, root, path).length === 0).length;
    if (matches !== 1) errors.push({ path: at, message: matches ? 'matches more than one form' : 'does not match any allowed form' });
  }
  if (schema.if) {
    const ok = validate(schema.if, value, root, path).length === 0;
    if (ok && schema.then) check(schema.then, value, root, path, errors);
    if (!ok && schema.else) check(schema.else, value, root, path, errors);
  }
}

module.exports = { validate };
