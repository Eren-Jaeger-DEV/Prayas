import os
import json
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
import structlog
from prayas.core.config import settings, PROJECT_ROOT
from prayas.core.staging import StagingDB

logger = structlog.get_logger(__name__)

class ReviewHTTPRequestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        # Redirect standard http server logs to our structured logger
        logger.info("web_server_request", message=format % args)

    def do_GET(self):
        parsed_url = urllib.parse.urlparse(self.path)
        path = parsed_url.path

        # 1. API: List batches
        if path == "/api/batches":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            
            staging = StagingDB()
            with staging.get_conn() as conn:
                cursor = conn.execute("""
                    SELECT batch_id, source_id, dataset_id, status, created_at, row_count, verification_results
                    FROM batches 
                    WHERE status IN ('quarantined', 'flagged')
                    ORDER BY created_at DESC
                """)
                rows = cursor.fetchall()
                
            batches_list = []
            for r in rows:
                v_results = {}
                if r["verification_results"]:
                    try:
                        v_results = json.loads(r["verification_results"])
                    except Exception:
                        pass
                batches_list.append({
                    "batch_id": r["batch_id"],
                    "source_id": r["source_id"],
                    "dataset_id": r["dataset_id"],
                    "status": r["status"],
                    "row_count": r["row_count"],
                    "created_at": r["created_at"],
                    "verification_results": v_results
                })
            self.wfile.write(json.dumps(batches_list).encode("utf-8"))
            return

        # 2. Static Dashboard Page (index.html)
        if path == "/" or path == "/index.html":
            static_file = os.path.join(PROJECT_ROOT, "prayas_data", "static", "index.html")
            if os.path.exists(static_file):
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                with open(static_file, "rb") as f:
                    self.wfile.write(f.read())
            else:
                self.send_error(404, "Static dashboard index.html not found.")
            return

        # 3. Handle unknown GET routes
        self.send_error(404, "Page Not Found")

    def do_POST(self):
        parsed_url = urllib.parse.urlparse(self.path)
        path = parsed_url.path

        # Read JSON POST body
        content_length = int(self.headers.get("Content-Length", 0))
        post_data = self.rfile.read(content_length)
        
        try:
            body = json.loads(post_data.decode("utf-8")) if post_data else {}
        except Exception:
            self.send_error(400, "Invalid JSON payload")
            return

        batch_id = body.get("batch_id")
        if not batch_id:
            self.send_error(400, "Missing 'batch_id' parameter")
            return

        staging = StagingDB()

        if path == "/api/batches/approve":
            staging.update_batch_status(batch_id, "approved")
            logger.info("Batch manually approved via Web UI", batch_id=batch_id)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"success": True, "message": f"Batch {batch_id} approved."}).encode("utf-8"))
            return

        if path == "/api/batches/reject":
            staging.update_batch_status(batch_id, "rejected")
            logger.info("Batch manually rejected via Web UI", batch_id=batch_id)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"success": True, "message": f"Batch {batch_id} rejected."}).encode("utf-8"))
            return

        self.send_error(404, "Action Not Found")

def start_server(port=8080):
    server_address = ("", port)
    httpd = HTTPServer(server_address, ReviewHTTPRequestHandler)
    logger.info("Starting Prayas review web server", port=port)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        logger.info("Stopping web server.")
        httpd.server_close()
