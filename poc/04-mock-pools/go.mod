module github.com/10wvw01/Pheromone-mini/poc/04-mock-pools

go 1.23.0

require (
 github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue v0.0.0
 github.com/10wvw01/Pheromone-mini/poc/03-task-journal-ack v0.0.0
)

replace github.com/10wvw01/Pheromone-mini/poc/01-posix-shm-queue => ../01-posix-shm-queue
replace github.com/10wvw01/Pheromone-mini/poc/03-task-journal-ack => ../03-task-journal-ack
