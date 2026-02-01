import sqlite3
import json
from datetime import datetime
from typing import List, Dict, Any

class ProfileManager:
    """
    Manages connection profiles and packet history in SQLite.
    """
    def __init__(self, db_path: str = "postmanx.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS profiles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT UNIQUE,
                    host TEXT NOT NULL,
                    port INTEGER DEFAULT 1883,
                    client_id TEXT,
                    last_connected_at DATETIME
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    packet_type TEXT,
                    direction TEXT,
                    details_json TEXT,
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
                )
            """)

    def log_packet(self, packet_dict: Dict):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "INSERT INTO history (packet_type, direction, details_json) VALUES (?, ?, ?)",
                (packet_dict['type'], packet_dict['direction'], json.dumps(packet_dict['details']))
            )

    def get_profiles(self) -> List[Dict]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("SELECT * FROM profiles ORDER BY last_connected_at DESC")
            return [dict(row) for row in cursor.fetchall()]

    def update_last_connected(self, name: str):
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("UPDATE profiles SET last_connected_at = ? WHERE name = ?", (datetime.now(), name))
