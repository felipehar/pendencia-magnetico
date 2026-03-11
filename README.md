## Cartão do projetista

#### Agendamento
* Geoex atualiza a cada duas horas começando 9:00
* Fluxo da programação baixa os CSVs a cada 2 horas começando 10:05
* Exemplo:
    * 9:00: Geoex começa a atualizar o job
    * 9:36: Geoex termina a atualização do job
    * 10:05: Fluxo da programação começa a baixar os CSVs
    * 10:11: Fluxo da programação termina de baixar os CSVs
    * 10:xx: OneDrive sincroniza arquivos na máquina robô
    * 10:30: Máquina robô sobe para o banco
    * 11:30: Máquina robô sobe para o banco (redundância de segurança sync OneDrive)
* Pode ser que o Geoex atrase mais de 1:05, e nesse caso a base ficará bastante defasada:
    * 9:00: Geoex começa a atualizar o job
    * 10:05: Fluxo da programação começa a baixar os CSVs (desatualizados, pois Geoex ainda não terminou)
    * 10:09: Geoex termina a atualização do job
    * 10:11: Fluxo da programação termina de baixar os CSVs
    * 10:xx: OneDrive sincroniza arquivos na máquina robô
    * 10:30: Máquina robô sobe para o banco (arquivos desatualizados)
    * 11:30: Máquina robô sobe para o banco (arquivos desatualizados)
    * 12:05: Fluxo da programação roda novamente para coletar o arquivo atualizado
* Conclusões importantes:
    * Geoex termina atualizações a cada 2 horas, partindo de 9:36