"""interview_knowledge 생성 (AIS-105).

면접 DB의 같은 테이블(backend Flyway V1)과 컬럼·제약·인덱스·시퀀스 이름이 같아야 한다. 데이터를
`pg_dump`로 번호까지 그대로 복사한다.

`vector` 확장은 관리자가 미리 만든다(일반 계정은 만들 수 없다). 없으면 여기서 실패한다.
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE interview_knowledge (
            idx             BIGSERIAL PRIMARY KEY,
            occupation      VARCHAR(50) NOT NULL,
            experience      VARCHAR(20) NOT NULL,
            intent_category VARCHAR(50),
            question_text   TEXT NOT NULL,
            ideal_answer    TEXT NOT NULL,
            answer_summary  TEXT,
            embedding       vector(768) NOT NULL
        )
    """)
    op.execute("CREATE INDEX idx_knowledge_occ_exp ON interview_knowledge (occupation, experience)")
    op.execute(
        "CREATE INDEX idx_knowledge_embedding_hnsw ON interview_knowledge "
        "USING hnsw (embedding vector_cosine_ops)"
    )


def downgrade() -> None:
    raise NotImplementedError("지식 데이터를 지우는 되돌리기는 두지 않는다. 새 버전을 추가한다")
