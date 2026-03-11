#!/usr/bin/env python3
"""
Simple HTTP service to switch HAProxy backends using the stats socket.
Runs inside the HAProxy container to provide a REST API for backend switching.
"""
import socket
import logging
from http.server import HTTPServer, BaseHTTPRequestHandler
import json

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

HAPROXY_SOCKET = '/var/run/haproxy.sock'


def send_haproxy_command(command):
    """Send a command to HAProxy stats socket and return the response"""
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.connect(HAPROXY_SOCKET)
        sock.send(f"{command}\n".encode())

        response = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            response += chunk

        sock.close()
        return response.decode('utf-8', errors='ignore')
    except Exception as e:
        logger.error(f"Error communicating with HAProxy: {e}")
        return None


def switch_backend(target_backend):
    """Switch the default backend for mysql_frontend using HAProxy map"""
    logger.info(f"Switching HAProxy to backend: {target_backend}")

    # Use HAProxy's "set map" command to change the backend
    cmd = f"set map /etc/haproxy/backend.map current_backend {target_backend}"
    result = send_haproxy_command(cmd)

    if result is not None:
        logger.info(f"✓ Updated backend map to: {target_backend}")
        logger.info(f"Response: {result}")
        return True
    else:
        logger.error(f"Failed to update backend map")
        return False


class SwitchHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        """Handle POST requests to switch backends"""
        if self.path == '/switch':
            content_length = int(self.headers.get('Content-Length', 0))
            body = self.rfile.read(content_length)

            try:
                data = json.loads(body) if body else {}
                target = data.get('backend', 'mysql_green')

                logger.info(f"Received switch request to: {target}")

                success = switch_backend(target)

                if success:
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.end_headers()
                    response = {'status': 'success', 'backend': target}
                    self.wfile.write(json.dumps(response).encode())
                else:
                    self.send_response(500)
                    self.send_header('Content-Type', 'application/json')
                    self.end_headers()
                    response = {'status': 'error', 'message': 'Failed to switch backend'}
                    self.wfile.write(json.dumps(response).encode())

            except Exception as e:
                logger.error(f"Error processing request: {e}")
                self.send_response(500)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                response = {'status': 'error', 'message': str(e)}
                self.wfile.write(json.dumps(response).encode())
        else:
            self.send_response(404)
            self.end_headers()

    def do_GET(self):
        """Handle GET requests for health check"""
        if self.path == '/health':
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            response = {'status': 'healthy'}
            self.wfile.write(json.dumps(response).encode())
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        """Override to use our logger"""
        logger.info(format % args)


def main():
    port = 8888
    server = HTTPServer(('0.0.0.0', port), SwitchHandler)
    logger.info(f"HAProxy switch API listening on port {port}")
    logger.info("POST /switch with {'backend': 'mysql_green'} to switch")
    server.serve_forever()


if __name__ == '__main__':
    main()
