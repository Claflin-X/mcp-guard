"""Strict configuration loading and proxy assembly."""
import json
import math
import os
import re
from pathlib import Path

from .middlewares import PolicyMiddleware, RedactMiddleware, RecorderMiddleware
from .pipeline import ConfigError, Node, Pipeline, PluginError, load_plugin
from .stdio_proxy import StdioProxy

def _object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ConfigError('duplicate JSON key: ' + key)
        result[key] = value
    return result

def _number(s):
    value = float(s)
    if not math.isfinite(value):
        raise ConfigError('non-finite JSON number')
    return value

def load_config(path):
    path = Path(path).resolve()
    try:
        with path.open(encoding='utf-8') as f:
            data = json.load(f, object_pairs_hook=_object, parse_constant=_number, parse_float=_number)
        if not isinstance(data, dict) or set(data) - {'upstream', 'middlewares'}:
            raise ConfigError('invalid top-level configuration')
        upstream = data.get('upstream', {})
        if not isinstance(upstream, dict) or set(upstream) - {'cmd', 'cwd', 'env', 'shutdown_timeout_s'}:
            raise ConfigError('invalid upstream')
        if 'cmd' in upstream:
            _cmd(upstream['cmd'])
        if 'cwd' in upstream and (not isinstance(upstream['cwd'], str) or not upstream['cwd']):
            raise ConfigError('invalid upstream cwd')
        env = upstream.get('env', {})
        if not isinstance(env, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in env.items()):
            raise ConfigError('invalid upstream env')
        timeout = upstream.get('shutdown_timeout_s', 5.0)
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
            raise ConfigError('invalid shutdown timeout')
        items = data.get('middlewares', [])
        if not isinstance(items, list):
            raise ConfigError('middlewares must be an array')
        for item in items:
            if not isinstance(item, dict) or set(item) - {'type', 'name', 'fail_mode', 'options', 'path'}:
                raise ConfigError('invalid middleware')
            typ = item.get('type')
            if typ not in ('builtin:policy', 'builtin:redact', 'builtin:recorder', 'plugin'):
                raise ConfigError('unknown middleware type')
            if 'name' in item and (not isinstance(item['name'], str) or not item['name']):
                raise ConfigError('invalid middleware name')
            if item.get('fail_mode', 'closed') not in ('open', 'closed') or not isinstance(item.get('options', {}), dict):
                raise ConfigError('invalid middleware options or fail_mode')
            if typ == 'plugin' and (not isinstance(item.get('path'), str) or not item['path']):
                raise ConfigError('plugin path required')
            if typ != 'plugin' and 'path' in item:
                raise ConfigError('path is only valid for plugins')
        return data, path.parent
    except ConfigError:
        raise
    except (OSError, ValueError, UnicodeError, RecursionError) as exc:
        raise ConfigError('cannot load configuration: ' + str(exc)) from exc

def _cmd(cmd):
    if not isinstance(cmd, list) or not cmd or not all(isinstance(x, str) and x for x in cmd):
        raise ConfigError('upstream cmd must be a nonempty string array')
    return cmd

def build_proxy(data, base_dir, cmd=None):
    upstream = data.get('upstream', {})
    command = _cmd(cmd if cmd is not None else upstream.get('cmd'))
    env = os.environ.copy()
    def expand(match):
        value = os.environ.get(match.group(1))
        if not value:
            raise ConfigError('missing or empty environment variable: ' + match.group(1))
        return value
    for key, value in upstream.get('env', {}).items():
        env[key] = re.sub(r'\$\{([A-Za-z_][A-Za-z0-9_]*)\}', expand, value)
    nodes = []
    classes = {'builtin:policy': PolicyMiddleware, 'builtin:redact': RedactMiddleware, 'builtin:recorder': RecorderMiddleware}
    try:
        for item in data.get('middlewares', []):
            typ = item['type']
            options = item.get('options', {}).copy()
            if typ == 'builtin:recorder' and isinstance(options.get('out'), str) and options['out']:
                options['out'] = str(Path(base_dir) / options['out'])
            middleware = load_plugin(item['path'], options, base_dir=base_dir) if typ == 'plugin' else classes[typ](options)
            nodes.append(Node(item.get('name', typ), middleware, item.get('fail_mode', 'closed')))
        return StdioProxy(command, Pipeline(nodes), cwd=upstream.get('cwd'), env=env,
                          shutdown_timeout_s=upstream.get('shutdown_timeout_s', 5.0))
    except Exception:
        Pipeline(nodes).close()
        raise
