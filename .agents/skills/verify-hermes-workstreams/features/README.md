# Mapa de verificação do Hermes Workstreams

Use as receitas no chat que poderia executar cada ação: `work_start`, `work_send`, `work_read`, `work_stop` e `work_close` partem do coordenador. A workstream tem outro chat. O comando `/workstreams` é uma entrada separada do Hermes.

## Receitas

| Percurso | Comando | Nível desta prova |
| --- | --- | --- |
| [Abrir em outro perfil](profiles.md) | `profiles` | Ferramentas, registro SQLite e entrega do plugin para um gateway simulado. O percurso no gateway real ainda está bloqueado. |
| [Receber e ler um relatório](reports.md) | `reports` | Aviso e leitura pelo plugin, com eventos de turno e gateway simulados. |
| [Conduzir, parar e fechar](controls.md) | `controls` | Respostas da ferramenta e destino da chamada, com gateway simulado. |

Leia [a skill](../SKILL.md) antes de chamar o verificador. Uma prova por fixture não cobre a interface do app, o gateway, nem o provedor. Registre separadamente o percurso que ficou sem prova. Não use `work_cleanup` para fechar uma workstream: a limpeza pode apagar os recursos Git de uma workstream fechada e não faz parte destas receitas.
