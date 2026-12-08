# Prova offline da integração de perfis

A execução usou o plugin 0.2.17, num commit anterior ao histórico público deste repositório. O verificador exportou os arquivos desse commit antes de executar os testes. O ambiente foi macOS arm64, Python 3.14 e pytest 9.2 de um venv de testes independente do Hermes.

| Comando | Resultado observado |
| --- | --- |
| `doctor` | Leitura e escrita negadas fora do estado descartável para o arquivo de teste. `bind` e `connect` TCP no loopback e `bind` Unix negados. Escrita no estado descartável confirmada. |
| `profiles` | 2 casos passaram. A abertura respeitou a configuração e `profile=""`. Após os hooks de outro perfil de fixture, o gateway simulado recebeu um único envio para a sessão original do coordenador. |
| `reports` | 5 casos passaram. O envio conteve o relatório devido, sem substituir seu texto por uma resposta posterior. `work_read` separou os textos e reuniu todas as páginas do relatório longo. |
| `controls` | 2 casos passaram. `work_send` distinguiu início de correção. A chamada de interrupção usou a sessão certa; fechar com arquivamento tirou a workstream da lista de abertas. |

As quatro execuções saíram com código `0`, sem stderr. Os logs sobreviveram à remoção dos diretórios `state.*`. Os três modos de teste não tentaram as operações auditadas de subprocesso, sinal ou socket.

**Limite:** os perfis, o gateway e os eventos de turno são fixtures. Não houve attach, modelo, observação de SOUL ou memória, turno de entrega no coordenador, compactação ou reinício. O caminho do plugin até a descoberta Git e `gateway attach` admite encerramento de subprocesso por sinal quando vence o prazo. O teste ponta a ponta não foi iniciado.
