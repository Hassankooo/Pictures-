# -*- coding: utf-8 -*-

import os
import json
import uuid
import psycopg2
from psycopg2.extras import RealDictCursor

DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()


def get_connection():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured.")
    return psycopg2.connect(DATABASE_URL)


def init_db():
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id SERIAL PRIMARY KEY,
                    sender_id TEXT UNIQUE NOT NULL,
                    name TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS quizzes (
                    id SERIAL PRIMARY KEY,
                    sender_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    source_filename TEXT,
                    questions_json TEXT NOT NULL,
                    parent_quiz_id INTEGER DEFAULT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS quiz_attempts (
                    id SERIAL PRIMARY KEY,
                    sender_id TEXT NOT NULL,
                    quiz_id INTEGER NOT NULL,
                    current_index INTEGER DEFAULT 0,
                    correct_count INTEGER DEFAULT 0,
                    wrong_count INTEGER DEFAULT 0,
                    unanswered_count INTEGER DEFAULT 0,
                    answers_json TEXT DEFAULT '[]',
                    status TEXT DEFAULT 'active',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS explanations (
                    id SERIAL PRIMARY KEY,
                    sender_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    messages_json TEXT NOT NULL,
                    completion_logs_json TEXT DEFAULT '[]',
                    last_read_page INTEGER DEFAULT 0,
                    last_read_at TEXT DEFAULT NULL,
                    note TEXT DEFAULT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS shared_quizzes (
                    id SERIAL PRIMARY KEY,
                    share_code TEXT UNIQUE NOT NULL,
                    quiz_id INTEGER NOT NULL REFERENCES quizzes(id) ON DELETE CASCADE,
                    owner_sender_id TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS transfer_sessions (
                    sender_id TEXT PRIMARY KEY,
                    item_type TEXT NOT NULL,
                    step TEXT NOT NULL,
                    selected_ids_json TEXT,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS starred_questions (
                    id SERIAL PRIMARY KEY,
                    sender_id TEXT NOT NULL,
                    quiz_id INTEGER NOT NULL,
                    quiz_title TEXT NOT NULL,
                    question_index INTEGER NOT NULL,
                    question_json TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(sender_id, quiz_id, question_index)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS oil_notes (
                    id SERIAL PRIMARY KEY,
                    sender_id TEXT NOT NULL,
                    quiz_id INTEGER NOT NULL,
                    quiz_title TEXT NOT NULL,
                    question_index INTEGER NOT NULL,
                    question_json TEXT NOT NULL,
                    items_json TEXT NOT NULL DEFAULT '[]',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(sender_id, quiz_id, question_index)
                )
            """)
            try:
                cur.execute("ALTER TABLE quizzes ADD COLUMN IF NOT EXISTS parent_quiz_id INTEGER DEFAULT NULL")
                cur.execute("ALTER TABLE explanations ADD COLUMN IF NOT EXISTS completion_logs_json TEXT DEFAULT '[]'")
                cur.execute("ALTER TABLE explanations ADD COLUMN IF NOT EXISTS last_read_at TEXT DEFAULT NULL")
            except Exception:
                conn.rollback()

            cur.execute("CREATE INDEX IF NOT EXISTS idx_users_sender_id ON users(sender_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_quizzes_sender_id ON quizzes(sender_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_attempts_sender_id ON quiz_attempts(sender_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_explanations_sender_id ON explanations(sender_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_starred_sender_id ON starred_questions(sender_id)")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_oil_sender_id ON oil_notes(sender_id)")
        conn.commit()
    finally:
        conn.close()


def save_user(sender_id, name=None):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users (sender_id, name) VALUES (%s, %s)
                ON CONFLICT (sender_id) DO UPDATE SET
                    name = COALESCE(EXCLUDED.name, users.name),
                    updated_at = CURRENT_TIMESTAMP
            """, (sender_id, name))
        conn.commit()
    finally:
        conn.close()


def get_user(sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM users WHERE sender_id = %s", (sender_id,))
            return cur.fetchone()
    finally:
        conn.close()


def save_quiz(sender_id, title, questions, source_filename="", parent_quiz_id=None):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            questions_json = json.dumps(questions, ensure_ascii=False)
            cur.execute("""
                INSERT INTO quizzes (sender_id, title, source_filename, questions_json, parent_quiz_id)
                VALUES (%s, %s, %s, %s, %s) RETURNING id
            """, (sender_id, title, source_filename, questions_json, parent_quiz_id))
            quiz_id = cur.fetchone()[0]
        conn.commit()
        return quiz_id
    finally:
        conn.close()


def get_quiz(quiz_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM quizzes WHERE id = %s AND sender_id = %s", (quiz_id, sender_id))
            row = cur.fetchone()
            if not row:
                return None
            row["questions"] = json.loads(row["questions_json"])
            return row
    finally:
        conn.close()


def get_user_quizzes(sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT id, title, source_filename, parent_quiz_id, created_at
                FROM quizzes
                WHERE sender_id = %s AND (parent_quiz_id IS NULL)
                ORDER BY created_at DESC
            """, (sender_id,))
            return cur.fetchall()
    finally:
        conn.close()


def get_mistake_quiz_by_parent(parent_quiz_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT * FROM quizzes
                WHERE parent_quiz_id = %s AND sender_id = %s
                ORDER BY created_at DESC LIMIT 1
            """, (parent_quiz_id, sender_id))
            row = cur.fetchone()
            if not row:
                return None
            row["questions"] = json.loads(row["questions_json"])
            return row
    finally:
        conn.close()


def delete_quiz(quiz_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM quiz_attempts WHERE quiz_id = %s AND sender_id = %s", (quiz_id, sender_id))
            cur.execute("""
                DELETE FROM starred_questions WHERE sender_id = %s AND quiz_id IN (
                    SELECT id FROM quizzes WHERE sender_id = %s AND (id = %s OR parent_quiz_id = %s)
                )
            """, (sender_id, sender_id, quiz_id, quiz_id))
            cur.execute("""
                DELETE FROM oil_notes WHERE sender_id = %s AND quiz_id IN (
                    SELECT id FROM quizzes WHERE sender_id = %s AND (id = %s OR parent_quiz_id = %s)
                )
            """, (sender_id, sender_id, quiz_id, quiz_id))
            cur.execute("DELETE FROM quiz_attempts WHERE quiz_id IN (SELECT id FROM quizzes WHERE sender_id = %s AND (id = %s OR parent_quiz_id = %s)) AND sender_id = %s",
                        (sender_id, quiz_id, quiz_id, sender_id))
            cur.execute("DELETE FROM quizzes WHERE id = %s AND sender_id = %s", (quiz_id, sender_id))
            cur.execute("DELETE FROM quizzes WHERE parent_quiz_id = %s AND sender_id = %s", (quiz_id, sender_id))
        conn.commit()
    finally:
        conn.close()


def create_attempt(sender_id, quiz_id):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE quiz_attempts
                SET status = 'stopped', updated_at = CURRENT_TIMESTAMP
                WHERE sender_id = %s AND status = 'active'
            """, (sender_id,))
            cur.execute("""
                INSERT INTO quiz_attempts (sender_id, quiz_id, current_index, correct_count, wrong_count, unanswered_count, answers_json, status)
                VALUES (%s, %s, 0, 0, 0, 0, '[]', 'active') RETURNING id
            """, (sender_id, quiz_id))
            attempt_id = cur.fetchone()[0]
        conn.commit()
        return attempt_id
    finally:
        conn.close()


def get_attempt(attempt_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM quiz_attempts WHERE id = %s AND sender_id = %s", (attempt_id, sender_id))
            row = cur.fetchone()
            if not row:
                return None
            row["answers"] = json.loads(row["answers_json"] or "[]")
            return row
    finally:
        conn.close()


def get_active_attempt(sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT * FROM quiz_attempts
                WHERE sender_id = %s AND status = 'active'
                ORDER BY updated_at DESC LIMIT 1
            """, (sender_id,))
            row = cur.fetchone()
            if not row:
                return None
            row["answers"] = json.loads(row["answers_json"] or "[]")
            return row
    finally:
        conn.close()


def get_quiz_latest_attempt(sender_id, quiz_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT * FROM quiz_attempts
                WHERE sender_id = %s AND quiz_id = %s
                ORDER BY updated_at DESC LIMIT 1
            """, (sender_id, quiz_id))
            row = cur.fetchone()
            if not row:
                return None
            row["answers"] = json.loads(row["answers_json"] or "[]")
            return row
    finally:
        conn.close()


def update_attempt(attempt_id, sender_id, current_index, correct_count, wrong_count, unanswered_count, answers, status="active"):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE quiz_attempts
                SET current_index = %s, correct_count = %s, wrong_count = %s, unanswered_count = %s,
                    answers_json = %s, status = %s, updated_at = CURRENT_TIMESTAMP
                WHERE id = %s AND sender_id = %s
            """, (current_index, correct_count, wrong_count, unanswered_count, json.dumps(answers, ensure_ascii=False), status, attempt_id, sender_id))
        conn.commit()
    finally:
        conn.close()


def stop_attempt(attempt_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE quiz_attempts
                SET status = 'stopped', updated_at = CURRENT_TIMESTAMP
                WHERE id = %s AND sender_id = %s
            """, (attempt_id, sender_id))
        conn.commit()
    finally:
        conn.close()


def complete_attempt(attempt_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE quiz_attempts
                SET status = 'completed', updated_at = CURRENT_TIMESTAMP
                WHERE id = %s AND sender_id = %s
            """, (attempt_id, sender_id))
        conn.commit()
    finally:
        conn.close()


def save_explanation(sender_id, title, messages):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            messages_json = json.dumps(messages, ensure_ascii=False)
            cur.execute("""
                INSERT INTO explanations (sender_id, title, messages_json)
                VALUES (%s, %s, %s) RETURNING id
            """, (sender_id, title, messages_json))
            exp_id = cur.fetchone()[0]
        conn.commit()
        return exp_id
    finally:
        conn.close()


def get_user_explanations(sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT id, title, completion_logs_json, last_read_page, created_at
                FROM explanations
                WHERE sender_id = %s
                ORDER BY created_at DESC
            """, (sender_id,))
            rows = cur.fetchall()
            results = []
            for r in rows:
                logs = json.loads(r["completion_logs_json"] or "[]")
                results.append({
                    "id": r["id"],
                    "title": r["title"],
                    "completion_count": len(logs),
                    "last_read_page": r["last_read_page"],
                    "created_at": r["created_at"]
                })
            return results
    finally:
        conn.close()


def get_explanation(explanation_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM explanations WHERE id = %s AND sender_id = %s", (explanation_id, sender_id))
            row = cur.fetchone()
            if not row:
                return None
            row["messages"] = json.loads(row["messages_json"] or "[]")
            row["completion_logs"] = json.loads(row["completion_logs_json"] or "[]")
            return row
    finally:
        conn.close()


def add_explanation_completion(explanation_id, sender_id, log_str):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT completion_logs_json FROM explanations WHERE id = %s AND sender_id = %s", (explanation_id, sender_id))
            row = cur.fetchone()
            if row:
                logs = json.loads(row[0] or "[]")
                logs.append(log_str)
                cur.execute("""
                    UPDATE explanations
                    SET completion_logs_json = %s, updated_at = CURRENT_TIMESTAMP
                    WHERE id = %s AND sender_id = %s
                """, (json.dumps(logs, ensure_ascii=False), explanation_id, sender_id))
        conn.commit()
    finally:
        conn.close()


def update_explanation_page(explanation_id, sender_id, page, log_str):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE explanations
                SET last_read_page = %s, last_read_at = %s, updated_at = CURRENT_TIMESTAMP
                WHERE id = %s AND sender_id = %s
            """, (page, log_str, explanation_id, sender_id))
        conn.commit()
    finally:
        conn.close()


def update_explanation_note(explanation_id, sender_id, note):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE explanations
                SET note = %s, updated_at = CURRENT_TIMESTAMP
                WHERE id = %s AND sender_id = %s
            """, (note, explanation_id, sender_id))
        conn.commit()
    finally:
        conn.close()


def create_quiz_share(quiz_id, sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT id FROM quizzes WHERE id = %s AND sender_id = %s",
                (quiz_id, sender_id)
            )
            if not cur.fetchone():
                return None

            cur.execute("""
                SELECT share_code FROM shared_quizzes
                WHERE quiz_id = %s AND owner_sender_id = %s
            """, (quiz_id, sender_id))

            existing = cur.fetchone()
            if existing:
                return existing["share_code"]

            share_code = uuid.uuid4().hex[:8].upper()

            cur.execute("""
                INSERT INTO shared_quizzes
                (share_code, quiz_id, owner_sender_id)
                VALUES (%s, %s, %s)
            """, (share_code, quiz_id, sender_id))

        conn.commit()
        return share_code
    finally:
        conn.close()


def get_shared_quiz(share_code):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT q.id, q.title, q.source_filename,
                       q.questions_json
                FROM shared_quizzes s
                JOIN quizzes q ON q.id = s.quiz_id
                WHERE s.share_code = %s
            """, (share_code.upper(),))

            row = cur.fetchone()
            if not row:
                return None

            row["questions"] = json.loads(row["questions_json"])
            return row
    finally:
        conn.close()


# ============================================================
# ACCOUNT TRANSFER HELPERS
# ============================================================

def set_transfer_session(sender_id, item_type, step, selected_ids):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO transfer_sessions (sender_id, item_type, step, selected_ids_json, updated_at)
                VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (sender_id) DO UPDATE SET
                    item_type = EXCLUDED.item_type,
                    step = EXCLUDED.step,
                    selected_ids_json = EXCLUDED.selected_ids_json,
                    updated_at = CURRENT_TIMESTAMP
            """, (sender_id, item_type, step, json.dumps(selected_ids, ensure_ascii=False)))
        conn.commit()
    finally:
        conn.close()


def get_transfer_session(sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT * FROM transfer_sessions WHERE sender_id = %s", (sender_id,))
            row = cur.fetchone()
            if not row:
                return None
            row["selected_ids"] = json.loads(row.get("selected_ids_json") or "[]")
            return row
    finally:
        conn.close()


def clear_transfer_session(sender_id):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM transfer_sessions WHERE sender_id = %s", (sender_id,))
        conn.commit()
    finally:
        conn.close()


def get_all_user_quizzes_for_transfer(sender_id):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT id, title, source_filename, parent_quiz_id, created_at
                FROM quizzes
                WHERE sender_id = %s AND parent_quiz_id IS NULL
                ORDER BY id ASC
            """, (sender_id,))
            return cur.fetchall()
    finally:
        conn.close()



def transfer_quizzes_to_account(from_sender_id, to_sender_id, quiz_ids):
    if not quiz_ids:
        return 0, 0
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id FROM quizzes
                WHERE sender_id = %s AND (id = ANY(%s) OR parent_quiz_id = ANY(%s))
            """, (from_sender_id, quiz_ids, quiz_ids))
            all_target_quiz_ids = [r[0] for r in cur.fetchall()]

            if not all_target_quiz_ids:
                return 0, 0

            cur.execute("""
                UPDATE quizzes
                SET sender_id = %s, updated_at = CURRENT_TIMESTAMP
                WHERE id = ANY(%s) AND sender_id = %s
            """, (to_sender_id, all_target_quiz_ids, from_sender_id))
            moved_quizzes = cur.rowcount

            cur.execute("""
                UPDATE quiz_attempts
                SET sender_id = %s, updated_at = CURRENT_TIMESTAMP
                WHERE quiz_id = ANY(%s) AND sender_id = %s
            """, (to_sender_id, all_target_quiz_ids, from_sender_id))
            moved_attempts = cur.rowcount

            cur.execute("""
                UPDATE starred_questions SET sender_id = %s
                WHERE quiz_id = ANY(%s) AND sender_id = %s
            """, (to_sender_id, all_target_quiz_ids, from_sender_id))
            cur.execute("""
                UPDATE oil_notes SET sender_id = %s, updated_at = CURRENT_TIMESTAMP
                WHERE quiz_id = ANY(%s) AND sender_id = %s
            """, (to_sender_id, all_target_quiz_ids, from_sender_id))

        conn.commit()
        return moved_quizzes, moved_attempts
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def transfer_explanations_to_account(from_sender_id, to_sender_id, exp_ids):
    if not exp_ids:
        return 0
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE explanations
                SET sender_id = %s, updated_at = CURRENT_TIMESTAMP
                WHERE id = ANY(%s) AND sender_id = %s
            """, (to_sender_id, exp_ids, from_sender_id))
            moved_exps = cur.rowcount
        conn.commit()
        return moved_exps
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ============================================================
# STARRED QUESTIONS & OIL NOTES
# ============================================================

def save_starred_question(sender_id, quiz_id, quiz_title, question_index, question):
    """Save/update the complete question for this user and quiz."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO starred_questions
                    (sender_id, quiz_id, quiz_title, question_index, question_json)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (sender_id, quiz_id, question_index) DO UPDATE SET
                    quiz_title = EXCLUDED.quiz_title,
                    question_json = EXCLUDED.question_json
                RETURNING id
            """, (str(sender_id), int(quiz_id), quiz_title,
                  int(question_index), json.dumps(question, ensure_ascii=False)))
            row = cur.fetchone()
        conn.commit()
        return row[0] if row else None
    finally:
        conn.close()


def get_starred_questions(sender_id, quiz_id=None):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if quiz_id is None:
                cur.execute("""
                    SELECT * FROM starred_questions
                    WHERE sender_id = %s ORDER BY created_at DESC, id DESC
                """, (str(sender_id),))
            else:
                cur.execute("""
                    SELECT * FROM starred_questions
                    WHERE sender_id = %s AND quiz_id = %s
                    ORDER BY question_index ASC
                """, (str(sender_id), int(quiz_id)))
            rows = cur.fetchall()
            for row in rows:
                row["question"] = json.loads(row.get("question_json") or "{}")
            return rows
    finally:
        conn.close()


def delete_starred_question(sender_id, starred_id):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM starred_questions WHERE sender_id = %s AND id = %s",
                        (str(sender_id), int(starred_id)))
            deleted = cur.rowcount
        conn.commit()
        return deleted > 0
    finally:
        conn.close()


def delete_all_starred_questions(sender_id):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM starred_questions WHERE sender_id = %s", (str(sender_id),))
            count = cur.rowcount
        conn.commit()
        return count
    finally:
        conn.close()


def delete_temporary_starred_quizzes(sender_id):
    """Remove hidden temporary quiz copies used to run starred-question tests."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id FROM quizzes
                WHERE sender_id = %s AND parent_quiz_id = -1
            """, (str(sender_id),))
            ids = [row[0] for row in cur.fetchall()]
            if ids:
                cur.execute("DELETE FROM quiz_attempts WHERE sender_id = %s AND quiz_id = ANY(%s)",
                            (str(sender_id), ids))
                cur.execute("DELETE FROM quizzes WHERE sender_id = %s AND id = ANY(%s)",
                            (str(sender_id), ids))
        conn.commit()
        return len(ids)
    finally:
        conn.close()


def ensure_oil_note(sender_id, quiz_id, quiz_title, question_index, question):
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO oil_notes
                    (sender_id, quiz_id, quiz_title, question_index, question_json, items_json)
                VALUES (%s, %s, %s, %s, %s, '[]')
                ON CONFLICT (sender_id, quiz_id, question_index) DO UPDATE SET
                    quiz_title = EXCLUDED.quiz_title,
                    question_json = EXCLUDED.question_json,
                    updated_at = CURRENT_TIMESTAMP
                RETURNING id
            """, (str(sender_id), int(quiz_id), quiz_title, int(question_index),
                  json.dumps(question, ensure_ascii=False)))
            row = cur.fetchone()
        conn.commit()
        return row[0] if row else None
    finally:
        conn.close()


def append_oil_item(sender_id, quiz_id, question_index, item):
    """Append an item in arrival order, locking the row to avoid lost updates."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT items_json FROM oil_notes
                WHERE sender_id = %s AND quiz_id = %s AND question_index = %s
                FOR UPDATE
            """, (str(sender_id), int(quiz_id), int(question_index)))
            row = cur.fetchone()
            if not row:
                raise ValueError("Oil note does not exist; call ensure_oil_note first.")
            items = json.loads(row[0] or "[]")
            item = dict(item)
            item["sequence"] = len(items) + 1
            items.append(item)
            cur.execute("""
                UPDATE oil_notes SET items_json = %s, updated_at = CURRENT_TIMESTAMP
                WHERE sender_id = %s AND quiz_id = %s AND question_index = %s
            """, (json.dumps(items, ensure_ascii=False), str(sender_id),
                  int(quiz_id), int(question_index)))
        conn.commit()
        return len(items)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def get_oil_notes(sender_id, quiz_id=None):
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if quiz_id is None:
                cur.execute("""
                    SELECT * FROM oil_notes WHERE sender_id = %s
                    ORDER BY created_at DESC, id DESC
                """, (str(sender_id),))
            else:
                cur.execute("""
                    SELECT * FROM oil_notes WHERE sender_id = %s AND quiz_id = %s
                    ORDER BY question_index ASC
                """, (str(sender_id), int(quiz_id)))
            rows = cur.fetchall()
            for row in rows:
                row["question"] = json.loads(row.get("question_json") or "{}")
                row["items"] = json.loads(row.get("items_json") or "[]")
            return rows
    finally:
        conn.close()


if __name__ == "__main__":
    init_db()
    print("Database initialized successfully.")
