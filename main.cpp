#include "templet.hpp"
#include <iostream>
#include <fstream>

int main(int argc, char* argv[])
{   
    bool master=true;
    templet::cfg cfg;
    templet::env env(cfg);

    cfg.file(std::string("wal.dat"));
    cfg.pool(10);// number of threads in worker node

    {
        std::ifstream wal("wal.dat");
        if(wal){
            cfg.resume(true);
            templet::walfix walfix;
            walfix("wal.dat",true);
            if(!(walfix.valid()||walfix.fixed())){
                std::cout << "error: cannot fix 'wal.dat'";
                return EXIT_FAILURE;
            }
        }
    }
    
    if(argc==1){ // local execution without networking
        master = true;    
        // uncomment for local loop testing with networking
        // cfg.srv();cfg.cli(std::string("127.0.0.1"),51717);
    }
    else if(argc==2){// server 
        master = true;
        cfg.srv(std::string("0.0.0.0"),static_cast<int>(std::stoul(argv[1])));
        cfg.pool(1);// the master node has no worker threads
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
 
        const int SIZE = 200;

        std::vector<int> N;
        std::vector<int> NxN;

        templet::map map(wal);

        if(master && pid==0){// in master 'process'
            N.resize(SIZE); NxN.resize(SIZE);
            for(int i=0; i<SIZE; i++) N[i]=i+1;

            std::cout << "please, enter something to start processing:";
            std::string str; std::cin >> str;

            map.init(SIZE);
            std::cout << "master is waiting for results..." << std::endl;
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
                else{ in >> NxN[iter];      // in master 'process'
                    std::cout<<N[iter]<<"*"<<N[iter]<<"="<<NxN[iter]<<std::endl;
                }
            }
        );
    });
    
    return EXIT_SUCCESS;
 }
