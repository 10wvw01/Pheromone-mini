SHELL := /bin/bash
.PHONY: check-env build test check-architecture deploy-single deploy-multi register e2e benchmark verify clean
check-env build check-architecture register benchmark verify:
	scripts/$@.sh
test:
	go test ./... -count=1
deploy-single deploy-multi:
	scripts/deploy.sh $(@:deploy-%=%)
e2e:
	scripts/e2e.sh $(MODE)
clean:
	rm -f build/{business-runtime,mock-event-bus,mock-data-pool,node-scheduler,coverage.out,task_[abcd].so,load.so}
