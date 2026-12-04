#!/usr/bin/env python3
"""Compare Pixi text and WebGL resources retained in real Chromium heap snapshots."""
import argparse
from collections import Counter
import json
import re
from pathlib import Path
import sys


def pixi_cache(snapshot, labels, webgl):
    meta = snapshot["snapshot"]["meta"]
    node_fields, edge_fields = meta["node_fields"], meta["edge_fields"]
    node_step, edge_step = len(node_fields), len(edge_fields)
    edge_count = node_fields.index("edge_count")
    edge_type, edge_name, edge_target = (edge_fields.index(name) for name in ("type", "name_or_index", "to_node"))
    property_type = meta["edge_types"][edge_type].index("property")
    nodes, edges, strings = snapshot["nodes"], snapshot["edges"], snapshot["strings"]
    offsets = [0]
    for index in range(edge_count, len(nodes), node_step):
        offsets.append(offsets[-1] + nodes[index] * edge_step)

    def properties(start, end):
        for index in range(start, end, edge_step):
            if edges[index + edge_type] == property_type:
                yield strings[edges[index + edge_name]], edges[index + edge_target]

    caches = {target for key, target in properties(0, len(edges)) if key == "_measurementCache"}
    if len(caches) != 1:
        raise ValueError("expected one active Pixi measurement cache")
    cache = caches.pop() // node_step
    items = dict(properties(offsets[cache], offsets[cache + 1]))["items"] // node_step
    keys = {label: set() for label in labels}
    for key, _ in properties(offsets[items], offsets[items + 1]):
        for label in labels:
            if key.startswith(label + "-") and "-wordWrap-" in key:
                keys[label].add(key)
    if not all(keys.values()):
        raise ValueError("required Cell labels are absent from the Pixi measurement cache")
    if not webgl:
        return keys, None

    def node_properties(node):
        return dict(properties(offsets[node // node_step], offsets[node // node_step + 1]))

    white_sources = {node_properties(target).get("_source") for key, target in properties(0, len(edges))
                     if key == "WHITE"}
    white_sources.discard(None)
    if len(white_sources) != 1:
        raise ValueError("expected one Pixi WHITE texture source")
    listeners = node_properties(white_sources.pop()).get("_events")
    listener_count = 0
    if listeners is not None:
        changes = node_properties(listeners).get("change")
        if changes is not None:
            change_node = changes // node_step
            element_type = meta["edge_types"][edge_type].index("element")
            entries = sum(edges[index + edge_type] == element_type
                          for index in range(offsets[change_node], offsets[change_node + 1], edge_step))
            listener_count = entries or int("context" in node_properties(changes))

    # V8 truncates snapshot strings. The combined program key starts with the vertex source.
    shader = re.compile(r"#define SHADER_NAME (graphics|big-triangle)-vertex(?:-\d+)?\b")
    name = node_fields.index("name")
    kind = node_fields.index("type")
    string_type = meta["node_types"][kind].index("string")
    program_keys = Counter()
    for start in range(0, len(nodes), node_step):
        if nodes[start + kind] != string_type:
            continue
        match = shader.match(strings[nodes[start + name]])
        if match:
            program_keys[match.group(1)] += 1
    if not all(program_keys[key] for key in ("graphics", "big-triangle")):
        raise ValueError("missing WebGL program keys from the active fixture")
    return keys, {"whiteTextureChangeListeners": listener_count, "shaderProgramKeys": dict(program_keys)}


def browser_diagnostics(snapshot):
    meta = snapshot["snapshot"]["meta"]
    node_fields, edge_fields = meta["node_fields"], meta["edge_fields"]
    node_step, edge_step = len(node_fields), len(edge_fields)
    kind, name, edge_count = (node_fields.index(key) for key in ("type", "name", "edge_count"))
    native = meta["node_types"][kind].index("native")
    synthetic = meta["node_types"][kind].index("synthetic")
    edge_kind, edge_name, edge_target = (edge_fields.index(key) for key in ("type", "name_or_index", "to_node"))
    internal = meta["edge_types"][edge_kind].index("internal")
    nodes, edges, strings = snapshot["nodes"], snapshot["edges"], snapshot["strings"]
    network_nodes = 0
    native_exceptions = set()
    console_nodes = set()
    offset = 0
    for index in range(0, len(nodes), node_step):
        end = offset + nodes[index + edge_count] * edge_step
        label = strings[nodes[index + name]]
        if nodes[index + kind] == native:
            if label == "blink::NetworkResourcesData::ResourceData":
                network_nodes += 1
            if label == "DOMException":
                native_exceptions.add(index)
        elif nodes[index + kind] == synthetic and label == "(Global handles)":
            for edge in range(offset, end, edge_step):
                if edges[edge + edge_kind] == internal and strings[edges[edge + edge_name]].endswith("/ DevTools console"):
                    console_nodes.add(edges[edge + edge_target])
        offset = end
    return network_nodes, {"nativeNodes": len(native_exceptions),
                           "retainedByDevToolsConsole": len(native_exceptions & console_nodes)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("early", type=Path)
    parser.add_argument("late", type=Path)
    parser.add_argument("--label", action="append", required=True, help="an exact visible Cell label")
    parser.add_argument("--verify-webgl", action="store_true", help="also check WebGL program keys and texture listeners")
    args = parser.parse_args()
    try:
        early, late = (json.loads(path.read_bytes()) for path in (args.early, args.late))
        (early_keys, early_webgl), (late_keys, late_webgl) = (
            pixi_cache(snapshot, args.label, args.verify_webgl) for snapshot in (early, late))
        counts = {label: {"early": len(early_keys[label]), "late": len(late_keys[label]),
                          "new": len(late_keys[label] - early_keys[label])} for label in early_keys}
        (early_network, early_exceptions), (late_network, late_exceptions) = (
            browser_diagnostics(snapshot) for snapshot in (early, late))
        result = {"cellLabels": counts,
                  "devtoolsNetworkResourceNodes": {"early": early_network, "late": late_network},
                  "domExceptionNodes": {"early": early_exceptions, "late": late_exceptions}}
        grows = any(value["new"] for value in counts.values())
        if args.verify_webgl:
            result["webgl"] = {"early": early_webgl, "late": late_webgl}
            grows |= late_webgl["whiteTextureChangeListeners"] > early_webgl["whiteTextureChangeListeners"]
            grows |= any(value > early_webgl["shaderProgramKeys"][key]
                         for key, value in late_webgl["shaderProgramKeys"].items())
        print(json.dumps(result, sort_keys=True))
        return int(grows)
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        print(error, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
