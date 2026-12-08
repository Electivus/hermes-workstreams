# Receber e ler um relatório

O coordenador recebe o relatório que a workstream devia, mesmo que ela tenha dado outra resposta enquanto o aviso esperava. A leitura separa o relatório da resposta mais recente.

## Sub-features

- `report-wake` entrega o relatório devido quando o coordenador deixa de estar ocupado.
- `report-read` separa `report` e `latest_reply`.
- `report-pages` lê o relatório inteiro, incluindo o meio que a prévia pode omitir.

## How to get to it (user POV)

Abra uma workstream no chat do coordenador. Quando ela concluir o turno pedido, procure a atualização no chat original. Peça `work_read` pela referência `W1`. Para a leitura inteira, comece com `offset=0` e siga `report_next_offset`. Passe o `text_version` da primeira página nas seguintes; se a ferramenta retornar `text_changed`, recomece a leitura.

## Driving it with verify-fixture.sh

Precondições: `doctor` passou. As respostas, o relógio e o estado do coordenador são sintéticos.

- Rode `"$VERIFY" reports "$SCRATCH" "$PYTHON" "$REV"`. O teste do atraso confere o texto do relatório enviado e exclui a resposta posterior e a pausa.
- No mesmo comando, os testes de leitura conferem `report` e `latest_reply` separadamente e juntam todas as páginas de um relatório, incluindo o marcador no meio.

## Gotchas

- `submit` capturado no gateway simulado não comprova execução de um turno de entrega. O caso da mudança de `text_version` entre páginas está fora desta seleção.
- O comando `/workstreams` e a transcrição do gateway são outras entradas. Este comando não as verifica.
