# docs

Roteiro para abrir o repositório ao público, recriando-o, e para mover as instalações feitas a partir do repositório antigo: `abrir-publico.md`.

## De onde veio o desenho

O plugin começou de um estudo de novembro de 2026, feito sobre o Hermes v0.23.1. As notas completas desse estudo não fazem parte deste repositório. Fica aqui o resumo do que mudou o desenho.

A ideia veio do "Bot Mode" do [Hermes Conduit](https://github.com/kaishi00/hermes-conduit-notifier), um projeto com licença MIT: um chat coordenador abre sessões que trabalham sozinhas e avisam quando terminam um turno. O Conduit chama funções internas do gateway (`tui_gateway.server`) de dentro do processo do Hermes, e boa parte dos cuidados dele existe por causa disso: em que thread chamar, como esperar respostas assíncronas e como não tomar a conexão de outro cliente. Este plugin fala o protocolo publicado `hermes-gateway-v1`, como qualquer cliente local, e esses problemas não se aplicam a ele.

O estudo também olhou o [hermes-spawn-session](https://github.com/Big-Whoop/hermes-spawn-session), que também usa as funções internas do gateway e espera uma API pública para criar sessões (hermes-agent #140199), o `mcp-serve` do próprio Hermes, a visão de agentes do Claude Code e o `sessions_spawn` do OpenClaw. Nenhum deles foi instalado nem executado.

Os cuidados do estudo que continuam valendo, e como o plugin os trata:

- Uma atualização mandada a um coordenador ocupado entra na fila e pode ser lida duas vezes. O plugin espera o coordenador ficar ocioso, junta eventos próximos e manda cada lote com um `submission_id`, que o gateway admite uma vez só.
- O fim do turno se decide em `on_session_end`, não em `post_llm_call`, que também dispara em turnos que falharam. O `on_session_end` também chega quando o Hermes encerra uma sessão parada, e isso não é interrupção.
- Uma compactação pode trocar o id da sessão. O plugin segue o hook `post_compaction` e guarda o primeiro id.
- Cada perfil carrega a própria cópia do plugin, e uma thread solta vê o perfil que lançou o gateway. As threads do plugin nascem com o perfil que atendem.
- O texto de uma workstream chega ao coordenador marcado como dado, nunca como a autorização do usuário.
- Aprovações e perguntas (`clarify`) só aparecem no chat que as fez. O coordenador avisa, e quem responde é quem abre o chat da workstream.
- Uma workstream é uma sessão comum (`source: gui`) e passa pela revisão de memória e skills do Hermes depois dos turnos.

## Fatos verificados ao vivo no Hermes v0.23.1

- Uma sessão criada por `session.create` (`source: gui`) pelo socket aparece como chat normal (`source=local`, `hidden=0`, com `cwd` e título).
- O turno continua depois que o cliente desconecta.
- Ela passa pela revisão de skills do Hermes, que dispara pela configuração (veja [Aprendizado](../README.md#aprendizado)).
