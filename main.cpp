#include "templet.hpp"
#include <iostream>

const int SIZE = 20;

int main(int argc, char* argv[])
{   
    bool master=true;
    templet::cfg cfg;
    templet::env env(cfg);

    cfg.file(std::string("wal.dat"));
    cfg.pool(10);// set thread pool size or '0' - for defaul size
    
    if(argc==1){ // local execution without networking
        master = true;    
        // uncomment for local loop testing with networking
        // cfg.srv();cfg.cli(std::string("127.0.0.1"),51717);
    }
    else if(argc==2){// server 
        master = true;
        cfg.srv(std::string("0.0.0.0"),static_cast<int>(std::stoul(argv[1])));
    }
    else if(argc==3){// client
        master = false;
        cfg.cli(std::string(argv[1]),static_cast<int>(std::stoul(argv[2])));
    }
    else{
        std::cout << "error: too many arguments";
        return EXIT_FAILURE;
    }
    
    env([&](unsigned pid,templet::wal& wal) {

        std::vector<int> N;
        std::vector<int> NxN;

        templet::map map(wal);

           if(master && pid==0){// in master 'process'
            N.resize(SIZE); NxN.resize(SIZE);
            for(int i=0; i<SIZE; i++) N[i]=i+1;
            map.init(SIZE);
        }
        
        map(
            [&](unsigned size){// in worker 'processes'
                N.resize(SIZE); NxN.resize(SIZE);        
            },
            [&](unsigned iter){ // in worker 'processes'
                NxN[iter] = N[iter] * N[iter];
                templet::env::delay(1.0);//simulate workload
            },
            [&](unsigned iter, std::ostream& out, bool mapped) {
                if(!mapped) out << N[iter]; // in master 'process' 
                else out << NxN[iter];      // in worker 'processes' after each 'map'
            },
            [&](unsigned iter, std::istream& in, bool mapped) {
                if(!mapped) in >> N[iter];  // in worker 'processes' befor all 'map'
                else in >> NxN[iter];       // in master 'process'
            }
        );

        if(master && pid==0){// in master 'process'
            for(int i=0;i<SIZE;i++){
                std::cout<<N[i]<<"*"<<N[i]<<"="<<NxN[i]<<std::endl;
                if(SIZE>6 && i==3) break;
            }
            if(SIZE>6){
                std::cout << "..." << std::endl;
                std::cout<<N[SIZE-1]<<"*"<<N[SIZE-1]<<"="<<NxN[SIZE-1]<<std::endl;
            }
        }
    });
    
    return EXIT_SUCCESS;
 }
