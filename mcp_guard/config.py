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

def load_config(path, *, validate_upstream=True):
    path = Path(path).resolve()
    try:
        with path.open(encoding='utf-8') as f:
            data = json.load(f, object_pairs_hook=_object, parse_constant=_number, parse_float=_number)
        if not isinstance(data, dict) or set(data) - {'upstream', 'middlewares', 'http_upstream', 'listen'}:
            raise ConfigError('invalid top-level configuration')
        upstream = data.get('upstream', {}) if validate_upstream else {}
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
    pipeline = build_pipeline(data, base_dir)
    try:
        return StdioProxy(command, pipeline, cwd=upstream.get('cwd'), env=env,
                          shutdown_timeout_s=upstream.get('shutdown_timeout_s', 5.0))
    except Exception:
        pipeline.close()
        raise

def load_pipeline_from_config(path):
    data, base_dir = load_config(path, validate_upstream=False)
    return build_pipeline(data, base_dir)

def build_pipeline(data, base_dir):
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
        return Pipeline(nodes)
    except Exception:
        Pipeline(nodes).close()
        raise


def build_http_proxy(data, base_dir, *, host=None, port=None, path=None, upstream_url=None):
    from urllib.parse import urlsplit
    from .http_proxy import HttpProxy

    remote = data.get('http_upstream', {})
    local = data.get('listen', {})
    if not isinstance(remote, dict) or set(remote) - {'url', 'headers', 'timeout_s'}:
        raise ConfigError('invalid http_upstream')
    if not isinstance(local, dict) or set(local) - {'host', 'port', 'path'}:
        raise ConfigError('invalid listen')
    host = local.get('host', '127.0.0.1') if host is None else host
    port = local.get('port', 8787) if port is None else port
    path = local.get('path', '/mcp') if path is None else path
    if (not isinstance(host, str) or not host.strip() or type(port) is not int
            or not 0 <= port <= 65535 or not isinstance(path, str)
            or not path.startswith('/') or re.search(r'[\s?#\x00-\x1f]', path)):
        raise ConfigError('invalid listen address or path')
    url = remote.get('url') if upstream_url is None else upstream_url
    try:
        if (not isinstance(url, str) or not url.startswith(('http://', 'https://'))
                or re.search(r'[\x00-\x20\x7f#\\]', url)):
            raise ValueError
        target = urlsplit(url)
        if (not target.hostname or target.username is not None or target.port == 0
                or target.netloc.endswith(':') or target.netloc.startswith('[')
                and not re.fullmatch(r'\[[^\]]+\](?::[0-9]+)?', target.netloc)):
            raise ValueError
        if ':' not in target.hostname:
            for label in target.hostname.rstrip('.').encode('idna').split(b'.'):
                if not re.fullmatch(rb'[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?', label):
                    raise ValueError
    except ValueError:
        raise ConfigError('invalid http_upstream url') from None
    timeout = remote.get('timeout_s', 30.0)
    if type(timeout) not in (float, int) or not 0 < timeout < math.inf:
        raise ConfigError('invalid http_upstream timeout')
    raw = remote.get('headers', {})
    if not isinstance(raw, dict):
        raise ConfigError('invalid http_upstream headers')
    secrets = set()

    def expand(match):
        value = os.environ.get(match[1])
        if not value:
            raise ConfigError('missing or empty HTTP header environment variable')
        secrets.add(value)
        return value

    headers = {}
    for key, template in raw.items():
        if (not isinstance(template, str) or not isinstance(key, str)
                or not re.fullmatch(r"[!#$%&'*+.^_|~0-9a-zA-Z-]+", key)):
            raise ConfigError('invalid HTTP header')
        value = re.sub(r'\$\{([A-Za-z_][A-Za-z0-9_]*)\}', expand, template)
        if re.search(r'[^\t\x20-\x7e\x80-\xff]', value):
            raise ConfigError('invalid HTTP header value')
        headers[key.lower()] = value
    pipeline = build_pipeline(data, base_dir)
    try:
        return HttpProxy((host, port), path, target, headers, timeout, secrets, pipeline)
    except BaseException:
        pipeline.close()
        raise
