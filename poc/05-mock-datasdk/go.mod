module github.com/10wvw01/Pheromone-mini/poc/05-mock-datasdk

go 1.23.0

require (
 github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue v0.0.0
 github.com/10wvw01/Pheromone-mini/poc/02-queue-notify v0.0.0
 github.com/10wvw01/Pheromone-mini/poc/03-task-journal-ack v0.0.0
 github.com/10wvw01/Pheromone-mini/poc/04-mock-pools v0.0.0
)

replace github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue => ../01-posix-shm-queue
replace github.com/10wvw01/Pheromone-mini/poc/02-queue-notify => ../02-queue-notify
replace github.com/10wvw01/Pheromone-mini/poc/03-task-journal-ack => ../03-task-journal-ack
replace github.com/10wvw01/Pheromone-mini/poc/04-mock-pools => ../04-mock-pools
