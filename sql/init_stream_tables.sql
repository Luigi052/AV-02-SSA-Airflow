CREATE TABLE IF NOT EXISTS genero_musical (
    id_genero VARCHAR(3) PRIMARY KEY,
    nome_genero VARCHAR(50) NOT NULL
);

CREATE TABLE IF NOT EXISTS descartados (
    total INTEGER NOT NULL
);

INSERT INTO genero_musical (id_genero, nome_genero)
VALUES
    ('001', 'POP'),
    ('002', 'ROCK'),
    ('003', 'RAP'),
    ('004', 'SOUL'),
    ('005', 'OUTROS')
ON CONFLICT (id_genero) DO UPDATE
SET nome_genero = EXCLUDED.nome_genero;
